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
import io.trino.operator.LocalPlannerAware;
import io.trino.operator.Operator;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorFactory;
import io.trino.spi.Page;

import javax.annotation.concurrent.GuardedBy;

import java.util.LinkedHashSet;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.operator.progressive.SnapshotBoundary.SNAPSHOT_ABORTED;
import static io.trino.operator.progressive.SnapshotBoundary.SNAPSHOT_BOUNDARY;
import static io.trino.operator.progressive.SnapshotBoundary.isAbortedSnapshot;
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
 * A failure of the wrapped operator while it processes a snapshot that is not the final result
 * does not fail the query. The snapshot is ended with {@link SnapshotBoundary#SNAPSHOT_ABORTED} instead,
 * so that the consumer drops it.
 * <p>
 * When no boundary ever arrives, this operator is a transparent pass-through.
 */
public class SnapshotReplayOperator
        implements Operator
{
    public static class SnapshotReplayOperatorFactory
            implements OperatorFactory, LocalPlannerAware
    {
        private final OperatorFactory delegate;

        @GuardedBy("this")
        private int liveOperators;
        @GuardedBy("this")
        private boolean noMoreOperators;
        @GuardedBy("this")
        private boolean delegateClosed;
        @GuardedBy("this")
        private final Set<Lifespan> finishedLifespans = new LinkedHashSet<>();

        public SnapshotReplayOperatorFactory(OperatorFactory delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        public OperatorFactory getDelegate()
        {
            return delegate;
        }

        @Override
        public void localPlannerComplete()
        {
            if (delegate instanceof LocalPlannerAware) {
                ((LocalPlannerAware) delegate).localPlannerComplete();
            }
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
        public synchronized void noMoreOperators(Lifespan lifespan)
        {
            // The delegate may still be asked to create operators for new snapshots
            // of already running drivers, so it is notified in closeDelegateIfDone
            finishedLifespans.add(lifespan);
        }

        @GuardedBy("this")
        private void closeDelegateIfDone()
        {
            // the delegate factory must stay open as long as a new snapshot may require a new operator
            if (noMoreOperators && liveOperators == 0 && !delegateClosed) {
                delegateClosed = true;
                // e.g. a join releases the build side only when it is notified about every lifespan
                finishedLifespans.forEach(delegate::noMoreOperators);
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
    // the current snapshot cannot be computed, and the rest of its input is dropped
    private boolean discarding;
    // why the current snapshot cannot be computed, when it failed in this operator
    private RuntimeException snapshotFailure;
    private boolean abortedBoundaryPending;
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
        if (finishing || flushing || abortedBoundaryPending) {
            return false;
        }
        if (discarding) {
            return true;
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
        checkState(!finishing && !flushing && !abortedBoundaryPending, "Operator does not need input");

        if (isSnapshotBoundary(page)) {
            if (discarding || isAbortedSnapshot(page)) {
                // The snapshot failed here or upstream. This is not a failure of the query,
                // because the snapshot is superseded by the following one.
                if (!discarding) {
                    replaceOperator();
                }
                discarding = false;
                snapshotFailure = null;
                abortedBoundaryPending = true;
                return;
            }
            flushing = true;
            try {
                operator.finish();
            }
            catch (RuntimeException e) {
                handleFailure(e);
            }
            return;
        }

        if (discarding || operator.isFinished()) {
            return;
        }
        try {
            operator.addInput(page);
        }
        catch (RuntimeException e) {
            handleFailure(e);
        }
    }

    @Override
    public Page getOutput()
    {
        if (abortedBoundaryPending) {
            abortedBoundaryPending = false;
            return SNAPSHOT_ABORTED;
        }
        if (discarding) {
            return null;
        }

        try {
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
        }
        catch (RuntimeException e) {
            handleFailure(e);
        }
        return null;
    }

    /**
     * An operator may fail for a partial input even though it does not fail for the complete input,
     * e.g. a division by an aggregate that is still zero. Such a failure only invalidates the snapshot.
     * Whether the failed snapshot is the final result is known only when the boundary or the end
     * of the input arrives, so the failure is kept until then.
     */
    private void handleFailure(RuntimeException failure)
    {
        if (flushing) {
            // the boundary of the snapshot has been received already, so this is not the final result
            flushing = false;
            resetOperatorAfterFailure(failure);
            abortedBoundaryPending = true;
            return;
        }
        if (finishing) {
            // the final result failed
            throw failure;
        }
        resetOperatorAfterFailure(failure);
        discarding = true;
        snapshotFailure = failure;
    }

    private void resetOperatorAfterFailure(RuntimeException failure)
    {
        try {
            replaceOperator();
        }
        catch (RuntimeException e) {
            // the state of the pipeline is unknown, so the failure cannot be contained
            if (e != failure) {
                failure.addSuppressed(e);
            }
            throw failure;
        }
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
        if (discarding) {
            // the input ended without a boundary, so the snapshot that failed is the final result
            RuntimeException failure = snapshotFailure;
            discarding = false;
            snapshotFailure = null;
            finishing = true;
            operator.finish();
            if (failure != null) {
                throw failure;
            }
            return;
        }
        finishing = true;
        // when flushing, the operator has been finished already, and its replacement will be finished upon creation
        operator.finish();
    }

    @Override
    public boolean isFinished()
    {
        return finishing && !flushing && !abortedBoundaryPending && operator.isFinished();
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
