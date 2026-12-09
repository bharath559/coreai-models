// Copyright 2026 Apple Inc.
//
// Use of this source code is governed by a BSD-3-clause license that can
// be found in the LICENSE file or at https://opensource.org/licenses/BSD-3-Clause

import Foundation
import Synchronization

/// Box to share the cancel Task between the synchronous onCancel
/// closure and the async caller of `withAsyncCancellationHandler` —
/// onCancel runs on a different executor, so this needs synchronization.
private final class CancelTaskBox: @unchecked Sendable {
    private let state = Mutex<Task<Void, Never>?>(nil)
    func store(_ task: Task<Void, Never>) {
        state.withLock { $0 = task }
    }
    func take() -> Task<Void, Never>? {
        state.withLock { $0 }
    }
}

/// An async counting semaphore.
///
/// `acquire()` is cancellable: a task cancelled while parked in `acquire()`
/// throws `CancellationError` promptly instead of hanging until `drain()` or
/// `release()` resumes it. `drain` exists for stream teardown — it resumes
/// every parked caller and makes later `acquire` calls return immediately —
/// but cancellation no longer depends on it.
actor AsyncPermits {
    private var available: Int
    // Waiters carry a token so the cancellation handler can find and remove
    // its own continuation (CheckedContinuation is not Equatable).
    private var waiters: [(id: UInt64, cont: CheckedContinuation<Void, Error>)] = []
    private var drained = false
    private var nextID: UInt64 = 0

    init(_ count: Int) {
        self.available = max(1, count)
    }

    /// Number of callers currently parked in `acquire()`. For tests only.
    var waiterCount: Int {
        waiters.count
    }

    /// Number of permits currently available. For tests only.
    var availableCount: Int {
        available
    }

    /// Acquire a permit, waiting in FIFO order if none is available.
    ///
    /// Throws `CancellationError` if the awaiting task is cancelled while
    /// queued. A cancelled waiter never consumes a permit: it is removed
    /// from the queue, so the next `release()` still hands its permit to
    /// the next waiter in line.
    func acquire() async throws {
        if drained { return }
        // Check before parking so an already-cancelled task never parks.
        // The install-time check below covers cancellation that lands
        // between this check and the suspension.
        try Task.checkCancellation()
        if available > 0 {
            available -= 1
            return
        }
        // Reserve a token before suspending so the cancellation handler
        // can match this waiter even if it runs before the continuation
        // is installed.
        let id = nextID
        nextID &+= 1

        try await withAsyncCancellationHandler {
            try await withCheckedThrowingContinuation {
                (cont: CheckedContinuation<Void, Error>) in
                if Task.isCancelled {
                    cont.resume(throwing: CancellationError())
                } else if drained {
                    cont.resume()
                } else {
                    waiters.append((id: id, cont: cont))
                }
            }
        } onCancel: {
            await self.cancelWaiter(id)
        }
    }

    /// A layer on top of `withTaskCancellationHandler` that provides an
    /// asynchronous `onCancel`. Kept as a private actor method (rather
    /// than a free function) so an actor-isolated `operation` closure —
    /// one that touches `waiters` — can be passed to it without a
    /// region-isolation error.
    ///
    /// `withTaskCancellationHandler`'s `onCancel` is synchronous by design —
    /// it must be fast and non-suspending, or it could deadlock waiting for
    /// a lock the cancelled task holds. This helper hands the work off to an
    /// unstructured Task (which is not a child of the cancelled task, so it
    /// won't itself be cancelled), and then awaits that Task before
    /// propagating a cancellation error, so the caller knows cleanup is
    /// done when it sees the throw.
    private func withAsyncCancellationHandler<T>(
        operation: () async throws -> T,
        onCancel: @Sendable @escaping () async -> Void
    ) async throws -> T {
        let box = CancelTaskBox()
        do {
            return try await withTaskCancellationHandler {
                try await operation()
            } onCancel: {
                box.store(Task { await onCancel() })
            }
        } catch {
            // If we got here because of cancellation, wait for the
            // onCancel work to finish removing the waiter before we
            // throw — so no waiter is left behind.
            if let task = box.take() {
                await task.value
            }
            throw error
        }
    }

    /// Remove a still-queued waiter and resume it throwing. Called from
    /// the async cancellation handler. The actor serializes this against
    /// `release()`, so a given waiter is popped by exactly one of the two
    /// and resumed exactly once.
    private func cancelWaiter(_ id: UInt64) {
        guard let idx = waiters.firstIndex(where: { $0.id == id }) else { return }
        let waiter = waiters.remove(at: idx)
        waiter.cont.resume(throwing: CancellationError())
    }

    func release() {
        guard !drained else { return }
        if !waiters.isEmpty {
            waiters.removeFirst().cont.resume()
        } else {
            available += 1
        }
    }

    /// Resume every parked caller and make later `acquire` calls return immediately.
    func drain() {
        drained = true
        let parked = waiters
        waiters.removeAll()
        for waiter in parked { waiter.cont.resume() }
    }
}

/// Holds a stream iterator so an `unfolding` closure can advance it across calls.
///
/// `@unchecked Sendable` rests on `AsyncThrowingStream(unfolding:)` calling its closure
/// serially, so only one `next` is ever in flight.
private final class IteratorBox<Element: Sendable>: @unchecked Sendable {
    private var iterator: AsyncThrowingStream<Element, Error>.AsyncIterator

    init(_ stream: AsyncThrowingStream<Element, Error>) {
        self.iterator = stream.makeAsyncIterator()
    }

    func next() async throws -> Element? {
        try await iterator.next()
    }
}

/// An `AsyncThrowingStream` that holds its producer to at most `depth` unconsumed elements.
///
/// `AsyncThrowingStream`'s own buffering is unbounded, which for large elements such as
/// decoded video frames lets a slow consumer grow the backlog without limit. Here the
/// producer takes a permit before each yield and the consumer returns one after each pull,
/// so nothing is dropped and the backlog is capped.
///
/// - Parameters:
///   - depth: Maximum unconsumed elements. Clamped to at least 1.
///   - produce: The producer body. Its `yield` argument suspends while the consumer is behind.
///     `yield` throws `CancellationError` if the producer task is cancelled while waiting
///     for a permit, so a cancelled producer unwinds promptly instead of hanging.
public func backpressuredStream<Element: Sendable>(
    depth: Int,
    produce:
        @escaping @Sendable (_ yield: @Sendable @escaping (Element) async throws -> Void)
        async throws -> Void
) -> AsyncThrowingStream<Element, Error> {
    let permits = AsyncPermits(depth)
    let (inner, continuation) = AsyncThrowingStream<Element, Error>.makeStream()

    let task = Task {
        do {
            try await produce { element in
                try await permits.acquire()
                continuation.yield(element)
            }
            continuation.finish()
        } catch {
            continuation.finish(throwing: error)
        }
    }
    continuation.onTermination = { _ in
        task.cancel()
        Task { await permits.drain() }
    }

    let box = IteratorBox(inner)
    return AsyncThrowingStream {
        do {
            guard let element = try await box.next() else {
                await permits.drain()
                return nil
            }
            await permits.release()
            return element
        } catch {
            await permits.drain()
            throw error
        }
    }
}
