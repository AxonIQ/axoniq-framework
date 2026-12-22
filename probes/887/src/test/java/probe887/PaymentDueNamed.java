package probe887;

import org.axonframework.messaging.eventhandling.annotation.Event;

/** A top-level payload class with an @Event name. */
@Event(namespace = "billing", name = "PaymentDue")
public record PaymentDueNamed(String orderId) {
}
