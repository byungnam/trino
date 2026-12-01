/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.operator.progressive;

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.Lifespan;
import io.trino.operator.DriverContext;
import io.trino.operator.Operator;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorFactory;
import io.trino.spi.Page;

import javax.annotation.concurrent.GuardedBy;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.operator.progressive.SnapshotBoundary.SNAPSHOT_BOUNDARY;
import static io.trino.operator.progressive.SnapshotBoundary.isSnapshotBoundary;
import static java.util.Objects.requireNonNull;

/**
 * Makes an arbitrary single-input operator usable downstream of a progressive snapshot source.
 * <p>
 * The wrapped operator is not aware of snapshots. Each snapshot is processed by a fresh instance
 * of the wrapped operator: when a {@link SnapshotBoundary} arrives, the current instance is finished
 * (as if its input had ended), its remaining output is drained, the boundary is forwarded downstream,
 * and a new instance is created for the next snapshot. This way every operator of the pipeline
 * computes its regular result for each partial input, and the last instance, which is finished
 * by the regular {@link #finish()} call, computes the final result.
 * <p>
 * When no boundary ever arrives, this operator is a transparent pass-through.
 */
public class SnapshotReplayOperator
        implements Operator
{
    public static class SnapshotReplayOperatorFactory
            implements OperatorFactory
    {
        private final OperatorFactory delegate;

        @GuardedBy("this")
        private int liveOperators;
        @GuardedBy("this")
        private boolean noMoreOperators;
        @GuardedBy("this")
        private boolean delegateClosed;

        public SnapshotReplayOperatorFactory(OperatorFactory delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        public OperatorFactory getDelegate()
        {
            return delegate;
        }

        @Override
        public synchronized Operator createOperator(DriverContext driverContext)
        {
            checkState(!noMoreOperators, "Factory is already closed");
            SnapshotReplayOperator operator = new SnapshotReplayOperator(this, driverContext);
            liveOperators++;
            return operator;
        }

        private synchronized Operator createDelegateOperator(DriverContext driverContext)
        {
            checkState(!delegateClosed, "Delegate factory is already closed");
            return delegate.createOperator(driverContext);
        }

        private synchronized void operatorClosed()
        {
            liveOperators--;
            closeDelegateIfDone();
        }

        @Override
        public synchronized void noMoreOperators()
        {
            noMoreOperators = true;
            closeDelegateIfDone();
        }

        @Override
        public void noMoreOperators(Lifespan lifespan)
        {
            // The delegate may still be asked to create operators for new snapshots
            // of already running drivers, so it is only closed in closeDelegateIfDone
        }

        @GuardedBy("this")
        private void closeDelegateIfDone()
        {
            // the delegate factory must stay open as long as a new snapshot may require a new operator
            if (noMoreOperators && liveOperators == 0 && !delegateClosed) {
                delegateClosed = true;
                delegate.noMoreOperators();
            }
        }

        @Override
        public OperatorFactory duplicate()
        {
            return new SnapshotReplayOperatorFactory(delegate.duplicate());
        }
    }

    private final SnapshotReplayOperatorFactory factory;
    private final DriverContext driverContext;

    private Operator operator;
    // a boundary was received and the current operator is producing the rest of its output
    private boolean flushing;
    private boolean finishing;
    private boolean closed;

    private SnapshotReplayOperator(SnapshotReplayOperatorFactory factory, DriverContext driverContext)
    {
        this.factory = requireNonNull(factory, "factory is null");
        this.driverContext = requireNonNull(driverContext, "driverContext is null");
        this.operator = factory.createDelegateOperator(driverContext);
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operator.getOperatorContext();
    }

    @Override
    public boolean acceptsSnapshotBoundary()
    {
        return true;
    }

    @Override
    public ListenableFuture<?> isBlocked()
    {
        return operator.isBlocked();
    }

    @Override
    public boolean needsInput()
    {
        if (finishing || flushing) {
            return false;
        }
        // An operator may finish before its input ends (e.g. LIMIT). The rest of the snapshot
        // is then irrelevant, but the upstream operators must keep running to produce the next
        // snapshot, so the input is accepted and dropped.
        return operator.isFinished() || operator.needsInput();
    }

    @Override
    public void addInput(Page page)
    {
        requireNonNull(page, "page is null");
        checkState(!finishing && !flushing, "Operator does not need input");

        if (isSnapshotBoundary(page)) {
            flushing = true;
            operator.finish();
            return;
        }

        if (operator.isFinished()) {
            return;
        }
        operator.addInput(page);
    }

    @Override
    public Page getOutput()
    {
        if (!operator.isFinished()) {
            Page page = operator.getOutput();
            if (page != null) {
                return page;
            }
        }

        if (flushing && operator.isFinished()) {
            // the snapshot is fully processed: forward the boundary and start over for the next snapshot
            flushing = false;
            replaceOperator();
            return SNAPSHOT_BOUNDARY;
        }
        return null;
    }

    private void replaceOperator()
    {
        closeOperator();
        operator = factory.createDelegateOperator(driverContext);
        if (finishing) {
            operator.finish();
        }
    }

    private void closeOperator()
    {
        OperatorContext operatorContext = operator.getOperatorContext();
        try {
            operator.close();
        }
        catch (Exception e) {
            throw new RuntimeException(e);
        }
        finally {
            driverContext.destroyOperatorContext(operatorContext);
        }
    }

    @Override
    public void finish()
    {
        finishing = true;
        // when flushing, the operator has been finished already, and its replacement will be finished upon creation
        operator.finish();
    }

    @Override
    public boolean isFinished()
    {
        return finishing && !flushing && operator.isFinished();
    }

    @Override
    public ListenableFuture<?> startMemoryRevoke()
    {
        return operator.startMemoryRevoke();
    }

    @Override
    public void finishMemoryRevoke()
    {
        operator.finishMemoryRevoke();
    }

    @Override
    public void close()
            throws Exception
    {
        if (closed) {
            return;
        }
        closed = true;
        try {
            // the operator context of the last instance is destroyed by the driver
            operator.close();
        }
        finally {
            factory.operatorClosed();
        }
    }
}
