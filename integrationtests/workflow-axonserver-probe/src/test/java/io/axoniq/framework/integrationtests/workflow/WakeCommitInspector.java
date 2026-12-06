/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWork;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Review probe helper for PR 799, not for merge: lists the work a unit of work still has queued after its invocation,
 * by phase, named after the class that registered each action. Attach it with
 * {@link #recordAfterInvocation(UnitOfWork, List)}: it reads the queue in the post-invocation phase, so it sees every
 * action registered for prepare-commit, commit, after-commit and completion.
 *
 * @author Mateusz Nowak
 */
final class WakeCommitInspector {

    private WakeCommitInspector() {
    }

    /**
     * Records the work queued after the invocation of the given unit of work into the given list.
     */
    static void recordAfterInvocation(UnitOfWork unitOfWork, List<String> into) {
        unitOfWork.runOnPostInvocation(context -> into.addAll(pendingWork(context)));
    }

    /**
     * Returns one line per queued action: its phase and the classes that registered it.
     */
    static List<String> pendingWork(ProcessingContext context) {
        var lines = new ArrayList<String>();
        try {
            var phaseActions = (Map<?, ? extends Collection<?>>) read(context, "phaseActions");
            phaseActions.forEach((phase, actions) -> actions.forEach(
                    action -> lines.add(phase + ": " + origins(action))));
            var completeHandlers = (Collection<?>) read(context, "completeHandlers");
            completeHandlers.forEach(handler -> lines.add("whenComplete: " + origins(handler)));
        } catch (ReflectiveOperationException e) {
            lines.add("unreadable: " + e);
        }
        return lines;
    }

    /**
     * Unwraps the lambdas an action is wrapped in and returns the classes outside the unit of work that created them.
     */
    private static List<String> origins(Object action) {
        var origins = new ArrayList<String>();
        collect(action, origins, 0);
        return origins;
    }

    private static void collect(Object target, List<String> origins, int depth) {
        if (target == null || depth > 6) {
            return;
        }
        var name = target.getClass().getName();
        if (!name.startsWith("org.axonframework.messaging.core.unitofwork.UnitOfWork")) {
            origins.add(name.replaceAll("\\$\\$Lambda.*", "\\$\\$Lambda"));
        }
        for (Field field : target.getClass().getDeclaredFields()) {
            if (java.lang.reflect.Modifier.isStatic(field.getModifiers())) {
                continue;
            }
            try {
                field.setAccessible(true);
                var value = field.get(target);
                if (value instanceof Function<?, ?> || value instanceof java.util.function.Consumer<?>
                        || (value != null && value.getClass().isRecord())
                        || (value != null && value.getClass().getName().contains("$$Lambda"))) {
                    collect(value, origins, depth + 1);
                }
            } catch (RuntimeException | IllegalAccessException ignored) {
                // a field we cannot read only shortens the chain of origins
            }
        }
    }

    private static Object read(Object target, String fieldName) throws ReflectiveOperationException {
        for (var type = target.getClass(); type != null; type = type.getSuperclass()) {
            try {
                Field field = type.getDeclaredField(fieldName);
                field.setAccessible(true);
                return field.get(target);
            } catch (NoSuchFieldException ignored) {
                // look in the superclass
            }
        }
        throw new NoSuchFieldException(fieldName + " on " + target.getClass());
    }
}
