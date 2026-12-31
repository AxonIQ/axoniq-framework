/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.index.util;

import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.annotation.Internal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * Shared logic of the {@link io.axoniq.framework.workflow.runtime.execution.WorkflowIndex} implementations.
 * <p>
 * Internal, because only implementations that keep their rows in tables need it.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
@Internal
public final class WorkflowIndexUtils {

    /**
     * The workflow module name of the rows that mark a workflow module as initialized. Such a row lives in the table
     * of the running workflows, with the name of the initialized module as its workflow id. No workflow module loads
     * it, as it never carries the name of that module.
     */
    public static final String CONFIG_MODULE = "__config";

    private WorkflowIndexUtils() {
        // Utility class
    }

    /**
     * Reads each given table on its own, and fails naming every table that cannot be read. For implementations of
     * {@link io.axoniq.framework.workflow.runtime.execution.WorkflowIndex#start()}.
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
                                + "application starts, or go back to the default index.",
                        failures.getFirst()
                );
                failures.stream().skip(1).forEach(exception::addSuppressed);
                throw exception;
            }
        });
    }
}
