package dev.actorframework.core;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Owns a single actor's state, mailbox and lifecycle, and runs its dispatch loop.
 *
 * <p>Implements configurable supervision (TASK-402): a failure from {@link Actor#preStart} or
 * {@link Actor#onMessage} is handled by this cell's own {@link SupervisorStrategy}, on this cell's
 * own dispatcher thread. A top-level actor (spawned via {@link ActorSystem#spawn}) always uses
 * {@link SupervisorStrategy#stop()} — log and stop alone, the M1 (TASK-107a) default, unchanged. A
 * child actor (spawned via {@link ActorContext#spawnChild}) uses whatever strategy its parent gave
 * it. See {@code docs/decisions/ADR-008-supervision-strategies-and-hierarchies.md} for full
 * semantics.
 */
final class ActorCell<T> {

  private static final Logger LOG = System.getLogger(ActorCell.class.getName());

  private final ActorSystem system;
  private final String id;
  private final Supplier<Actor<T>> factory;
  private final ActorCell<?> parent;
  private final SupervisorStrategy strategy;
  private final Journal journal;
  private final MessageCodec<T> codec;
  private Actor<T> actor;
  private final Mailbox<T> mailbox = new Mailbox<>();
  private final ActorRefImpl ref = new ActorRefImpl();
  private final ActorContext<T> context = new ActorContextImpl();
  private final AtomicBoolean stopRequested = new AtomicBoolean(false);
  private final AtomicBoolean terminated = new AtomicBoolean(false);
  private final Set<ActorCell<?>> children = ConcurrentHashMap.newKeySet();
  private final ConcurrentHashMap<ActorRef<?>, Object> watchedBy = new ConcurrentHashMap<>();

  ActorCell(
      ActorSystem system,
      String id,
      Supplier<Actor<T>> factory,
      ActorCell<?> parent,
      SupervisorStrategy strategy,
      Journal journal,
      MessageCodec<T> codec) {
    this.system = system;
    this.id = id;
    this.factory = factory;
    this.parent = parent;
    this.strategy = strategy;
    this.journal = journal;
    this.codec = codec;
    this.actor = factory.get();
  }

  String id() {
    return id;
  }

  ActorRef<T> ref() {
    return ref;
  }

  ActorCell<?> parent() {
    return parent;
  }

  Set<ActorCell<?>> children() {
    return children;
  }

  boolean isStopRequested() {
    return stopRequested.get();
  }

  /**
   * Requests that this actor stop. Idempotent. Closes the mailbox immediately, which discards any
   * queued-but-unprocessed messages (TASK-107) and unblocks any sender waiting in {@link
   * ActorRef#tell}; the actor itself stops once it finishes the message it is currently processing,
   * if any. Every actor this one supervises (transitively) is stopped the same way (TASK-402).
   */
  void requestStop() {
    if (!stopRequested.compareAndSet(false, true)) {
      return;
    }
    mailbox.close();
    // Iterative, not recursive: a deep hierarchy must not grow the call stack one frame per level.
    Deque<ActorCell<?>> pending = new ArrayDeque<>(children);
    while (!pending.isEmpty()) {
      ActorCell<?> cell = pending.poll();
      if (cell.stopRequested.compareAndSet(false, true)) {
        cell.mailbox.close();
        pending.addAll(cell.children);
      }
    }
  }

  /**
   * Entry point for this actor's dispatcher thread. {@code finishTermination()} always runs, even
   * if {@code dispatchLoop()} throws something not already caught internally (e.g. an {@link
   * Error}) — otherwise this cell would never close its journal, deregister itself, or mark itself
   * terminated.
   */
  void run() {
    boolean started;
    try {
      actor.preStart(context);
      started = true;
    } catch (Throwable t) {
      started = handleFailureAndDecideContinue(t, null);
    }
    try {
      if (started) {
        dispatchLoop();
      }
    } finally {
      finishTermination();
    }
  }

  /**
   * Drains a journal-replay iterator first (TASK-601), then falls through to the mailbox — one
   * loop, not two, so every {@link SupervisorStrategy} directive and the poison-message guarantee
   * (ADR-004) apply unchanged whether a message came from replay or is live. A corrupt record or an
   * I/O failure while recovering or journaling is a fatal recovery error, not an actor failure:
   * logged and the actor stops immediately via {@link #requestStop()} (#47), without consulting
   * {@link #strategy}. See {@code docs/decisions/ADR-016-durable-actor-journal-and-recovery.md}.
   */
  private void dispatchLoop() {
    Iterator<T> recovery;
    try {
      recovery = journal != null ? replayIterator() : Collections.emptyIterator();
    } catch (RuntimeException e) {
      stopAfterRecoveryFailure(e);
      return;
    }
    while (true) {
      T message;
      try {
        message = nextMessage(recovery);
      } catch (RuntimeException e) {
        stopAfterRecoveryFailure(e);
        return;
      }
      if (message == null) {
        // Mailbox closed (explicit stop) and drained: exit without a failure.
        return;
      }
      try {
        actor.onMessage(context, message);
      } catch (Throwable t) {
        if (!handleFailureAndDecideContinue(t, message)) {
          return;
        }
      }
    }
  }

  /**
   * Returns the next replayed record if any remain, otherwise the next live mailbox message
   * (journaling it write-ahead — before {@code onMessage} runs — if this actor is persistent).
   * {@code null} means the mailbox is closed and drained.
   */
  private T nextMessage(Iterator<T> recovery) {
    // A stop requested mid-replay takes effect after the current record, the same as for live
    // messages (#49); the mailbox is already closed, so take() below returns null.
    if (!stopRequested.get() && recovery.hasNext()) {
      return recovery.next();
    }
    T message = mailbox.take();
    if (message != null && journal != null) {
      journal.append(codec.encode(message));
    }
    return message;
  }

  /** Reads this actor's whole journal once and decodes it lazily, one record per {@code next()}. */
  private Iterator<T> replayIterator() {
    Iterator<byte[]> raw = journal.readAll().iterator();
    return new Iterator<>() {
      @Override
      public boolean hasNext() {
        return raw.hasNext();
      }

      @Override
      public T next() {
        return codec.decode(raw.next());
      }
    };
  }

  /**
   * Logs a fatal recovery/journal failure and stops this actor through {@link #requestStop()}, like
   * every other exit path — closing the mailbox releases any sender blocked on it, and the stop
   * cascades to children (#47).
   */
  private void stopAfterRecoveryFailure(RuntimeException failure) {
    LOG.log(
        Level.ERROR,
        "Actor '" + id + "' failed to recover or journal a message; stopping.",
        failure);
    requestStop();
  }

  /**
   * Applies this cell's {@link SupervisorStrategy} to a failure from {@code preStart} or {@code
   * onMessage}, returning whether the caller should keep processing ({@link Directive#RESUME} or
   * {@link Directive#RESTART}) or not ({@link Directive#STOP} or {@link Directive#ESCALATE}).
   *
   * <p>A {@link Directive#RESTART} that itself fails (the fresh instance's {@code preStart} throws)
   * re-decides the strategy for that new failure and loops rather than recursing, so a
   * persistently-broken {@code preStart} cannot grow the call stack.
   */
  private boolean handleFailureAndDecideContinue(Throwable failure, T message) {
    Throwable currentFailure = failure;
    T currentMessage = message;
    while (true) {
      switch (strategy.decide(currentFailure)) {
        case RESUME -> {
          log(currentFailure, currentMessage, "resuming with existing state");
          return true;
        }
        case RESTART -> {
          log(currentFailure, currentMessage, "restarting");
          Throwable restartFailure = currentFailure;
          T restartMessage = currentMessage;
          safelyRun(() -> actor.preRestart(context, restartFailure, restartMessage), "preRestart");
          actor = factory.get();
          try {
            actor.preStart(context);
            safelyRun(() -> actor.postRestart(context, restartFailure), "postRestart");
            return true;
          } catch (Throwable t) {
            // The fresh instance's own preStart failed: re-decide for this new failure and loop.
            currentFailure = t;
            currentMessage = null;
          }
        }
        case STOP -> {
          log(
              currentFailure,
              currentMessage,
              "stopping" + (children.isEmpty() ? "" : " (and its children)"));
          requestStop();
          return false;
        }
        case ESCALATE -> {
          log(currentFailure, currentMessage, "escalating to its supervisor");
          escalate();
          return false;
        }
      }
    }
  }

  /**
   * Stops this actor's whole ancestor chain up to the root (each ancestor's own {@link
   * #requestStop()} cascades back down to that ancestor's own children, per {@link
   * #requestStop()}), then stops this actor itself — necessary if this actor has no parent (a
   * top-level actor cannot reach this branch today, since its strategy is always {@link
   * SupervisorStrategy#stop()}; kept for when a future strategy makes it reachable), and harmless
   * (idempotent) otherwise.
   */
  private void escalate() {
    ActorCell<?> ancestor = parent;
    while (ancestor != null) {
      ancestor.requestStop();
      ancestor = ancestor.parent;
    }
    requestStop();
  }

  private void log(Throwable failure, T message, String outcome) {
    LOG.log(
        Level.ERROR,
        "Actor '" + id + "' threw while processing message [" + message + "]; " + outcome + ".",
        failure);
  }

  private void finishTermination() {
    safelyRun(() -> actor.postStop(context), "postStop");
    if (journal != null) {
      safelyRun(journal::close, "journal close");
    }
    terminated.set(true);
    for (ActorRef<?> watcher : watchedBy.keySet()) {
      notifyWatcherIfPresent(watcher);
    }
    system.deregister(this);
  }

  /** Death watch (M6, ADR-017): registers {@code watcher} to be sent {@code message} on stop. */
  void addWatcher(ActorRef<?> watcher, Object message) {
    watchedBy.put(watcher, message);
  }

  /** Death watch (M6, ADR-017): cancels a previously registered watch, if still pending. */
  void removeWatcher(ActorRef<?> watcher) {
    watchedBy.remove(watcher);
  }

  /**
   * Death watch (M6, ADR-017): delivers {@code watcher}'s pending message, if it still has one.
   * Used both by {@link #finishTermination()} and by {@link ActorSystem#watch} to close the race
   * between a late watch and this cell's own concurrent termination. {@link
   * ConcurrentHashMap#remove} is the exactly-once mechanism: whichever caller's {@code remove}
   * actually returns the message is the one that delivers it — the other sees {@code null} and does
   * nothing.
   */
  void notifyWatcherIfPresent(ActorRef<?> watcher) {
    Object message = watchedBy.remove(watcher);
    if (message != null) {
      deliver(watcher, message);
    }
  }

  @SuppressWarnings("unchecked")
  private static void deliver(ActorRef<?> ref, Object message) {
    ((ActorRef<Object>) ref).tell(message);
  }

  private void safelyRun(ThrowingAction action, String hookName) {
    try {
      action.run();
    } catch (Throwable t) {
      LOG.log(Level.WARNING, "Actor '" + id + "' threw from " + hookName + "(); ignoring.", t);
    }
  }

  @FunctionalInterface
  private interface ThrowingAction {
    void run() throws Exception;
  }

  private final class ActorRefImpl implements ActorRef<T> {
    @Override
    public void tell(T message) {
      if (terminated.get()) {
        return;
      }
      mailbox.offer(message);
    }

    @Override
    public String id() {
      return id;
    }

    @Override
    public boolean isTerminated() {
      return terminated.get();
    }
  }

  private final class ActorContextImpl implements ActorContext<T> {
    @Override
    public ActorRef<T> self() {
      return ref;
    }

    @Override
    public ActorSystem system() {
      return system;
    }

    @Override
    public <C> ActorRef<C> spawnChild(Supplier<Actor<C>> childFactory, String name) {
      return spawnChild(childFactory, name, SupervisorStrategy.stop());
    }

    @Override
    public <C> ActorRef<C> spawnChild(
        Supplier<Actor<C>> childFactory, String name, SupervisorStrategy childStrategy) {
      return system.spawnChild(ActorCell.this, childFactory, name, childStrategy);
    }

    @Override
    public void watch(ActorRef<?> target, T onTerminated) {
      system.watch(target, ref, onTerminated);
    }

    @Override
    public void unwatch(ActorRef<?> target) {
      system.unwatch(target, ref);
    }
  }
}
