package probe887;

import org.axonframework.messaging.eventhandling.annotation.Event;

/** Nested payload classes: one as it is, one with the @Event name the page advises. */
public class Order {

    public record PaymentDue(String orderId) {
    }

    @Event(name = "Order$PaymentDueRenamed")
    public record PaymentDueRenamed(String orderId) {
    }
}
