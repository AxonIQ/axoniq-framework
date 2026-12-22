package probe887;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/** A plain class: XStream can't write records. */
public class PaymentReminder {

    private final String orderId;

    @JsonCreator
    public PaymentReminder(@JsonProperty("orderId") String orderId) {
        this.orderId = orderId;
    }

    public String getOrderId() {
        return orderId;
    }
}
