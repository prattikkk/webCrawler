package com.udacity.webcrawler.profiler;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.time.Clock;
import java.util.Objects;
import java.lang.reflect.InvocationTargetException;
import java.time.Duration;
import java.time.Instant;

/**
 * A method interceptor that checks whether {@link Method}s are annotated with the {@link Profiled}
 * annotation. If they are, the method interceptor records how long the method invocation took.
 */
final class ProfilingMethodInterceptor implements InvocationHandler {

  private final Clock clock;
  private final Object delegate;
  private final ProfilingState state;

  // TODO: You will need to add more instance fields and constructor arguments to this class.
  ProfilingMethodInterceptor(
          Object delegate,
          ProfilingState state,
          Clock clock) {

    this.delegate = Objects.requireNonNull(delegate);
    this.state = Objects.requireNonNull(state);
    this.clock = Objects.requireNonNull(clock);
  }

  @Override
  public Object invoke(Object proxy, Method method, Object[] args)
          throws Throwable {

    if (method.getDeclaringClass() == Object.class) {
      return method.invoke(delegate, args);
    }

    if (!method.isAnnotationPresent(Profiled.class)) {
      return method.invoke(delegate, args);
    }

    Instant start = clock.instant();

    try {
      return method.invoke(delegate, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    } finally {
      Duration elapsed =
              Duration.between(start, clock.instant());

      state.record(
              delegate.getClass(),
              method,
              elapsed);
    }
  }
}
