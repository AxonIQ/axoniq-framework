/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.annotation.Internal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * Shared logic of the {@link WorkflowIndex} implementations.
 * <p>
 * Internal, because only implementations of a {@link WorkflowIndex} that keep their rows in tables need it.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
@Internal
public final class WorkflowIndexUtil {

    private WorkflowIndexUtil() {
        // Utility class
    }

    /**
     * Reads each given table on its own, and fails naming every table that cannot be read. For implementations of
     * {@link WorkflowIndex#checkTables()}.
     *
     * @param tables the names of the tables of the index
     * @param read   reads the table of the given name, in a transaction of its own
     * @return a future completing once every table was read, or failing with an {@link AxonConfigurationException}
     * that names the tables that cannot be read, with the first failure as its cause
     */
    public static CompletableFuture<Void> checkTables(List<String> tables,
                                                      Function<String, CompletableFuture<Void>> read) {
        var reads = tables.stream()
                          .map(table -> CompletableFuture.completedFuture(table)
                                                         .thenCompose(read)
                                                         .handle((ignored, failure) -> failure))
                          .toList();
        return CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new)).thenRun(() -> {
            var unreadable = new ArrayList<String>();
            var failures = new ArrayList<Throwable>();
            for (int i = 0; i < tables.size(); i++) {
                var failure = reads.get(i).getNow(null);
                if (failure != null) {
                    unreadable.add(tables.get(i));
                    failures.add(failure);
                }
            }
            if (!failures.isEmpty()) {
                var exception = new AxonConfigurationException(
                        "The workflow index cannot read its tables " + unreadable + ". Create them before the "
                                + "application starts, or go back to the default index, in Spring Boot by removing "
                                + "axon.workflow.index.store.",
                        failures.getFirst()
                );
                failures.stream().skip(1).forEach(exception::addSuppressed);
                throw exception;
            }
        });
    }
}
