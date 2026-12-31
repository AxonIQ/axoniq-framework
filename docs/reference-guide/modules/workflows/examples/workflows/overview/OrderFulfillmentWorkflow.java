/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package workflows.overview;

import io.axoniq.framework.workflow.annotation.Workflow;
import io.axoniq.framework.workflow.dsl.simple.SimpleWorkflowContext;

import java.time.Duration;

import static io.axoniq.framework.workflow.dsl.api.EventAssociationsUtils.equalsTo;
import static io.axoniq.framework.workflow.runtime.association.Associations.associate;
import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;

/**
 * The workflow sample on the home page of the Axoniq Library, which lives in the axoniq-library-site repository.
 * <p>
 * The home page shows a figure next to this sample, with one row for every three lines of code. When changing the steps,
 * their names or their number of lines, change {@code content/home/modules/ROOT/partials/home/workflow.html} in that
 * repository as well. The home page includes the latest released version, so the sample has to exist on the release
 * branches too.
 */
public class OrderFulfillmentWorkflow {

    // tag::execute-method[]
    @Workflow(idProperty = "orderId", startOnEventName = "OrderPlaced")
    public void execute(SimpleWorkflowContext workflow) {

        workflow.awaitExecute("reserveStock", Boolean.class,
                InventoryService::reserveStock);

        workflow.awaitExecute("initiatePayment", workflow.workflowPayload(),
                PaymentService::initiatePayment);

        workflow.awaitEvent("awaitPayment", PaymentConfirmed.class,
                associate(payloadProperty("orderId"),
                        equalsTo(workflow.workflowPayload().get("orderId"))),
                step -> step.timeout(Duration.ofMinutes(15)));
    }
    // end::execute-method[]
}
