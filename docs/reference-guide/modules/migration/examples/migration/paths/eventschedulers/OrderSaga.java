/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package migration.paths.eventschedulers;

import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.modelling.saga.SagaEventHandler;

class OrderSaga {

    private ScheduleToken paymentDueToken;

    // tag::cancel-from-handler[]
    @SagaEventHandler(associationProperty = "orderId")
    public void on(OrderPaid event, EventScheduler eventScheduler) {
        eventScheduler.cancelSchedule(paymentDueToken);
    }
    // end::cancel-from-handler[]
}

record OrderPaid(String orderId) {

}
