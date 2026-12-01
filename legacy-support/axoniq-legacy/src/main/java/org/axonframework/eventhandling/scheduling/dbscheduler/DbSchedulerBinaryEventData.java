/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import org.axonframework.eventhandling.scheduling.StoredEventConverter;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;

import java.io.Serial;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Objects;

import static java.lang.String.format;

/**
 * Pojo holding a scheduled event for the task created by
 * {@link DbSchedulerEventScheduler#binaryTask(java.util.function.Supplier)}, in binary form, optimized for size. It is
 * stored by the {@link com.github.kagkarlsson.scheduler.serializer.Serializer} of the db-scheduler
 * {@link com.github.kagkarlsson.scheduler.Scheduler}, Java serialization by default. The payload and metadata it holds
 * are converted with the {@link org.axonframework.conversion.Converter} of the {@link DbSchedulerEventScheduler}.
 * <p>
 * The short field names and the {@code serialVersionUID} are those of Axon Framework 4.13, so that both versions read
 * each other's tasks.
 *
 * @author Gerard Klijs
 * @since 4.8.0
 */
public class DbSchedulerBinaryEventData implements Serializable {

    /**
     * The value Java serialization computed for the Axon Framework 4.13 version of this class, which declared none.
     */
    @Serial
    private static final long serialVersionUID = 5490561342395105748L;

    private byte[] p;
    private String c;
    private @Nullable String r;
    private byte @Nullable [] m;

    @SuppressWarnings({"NotNullFieldNotInitialized", "unused"})
    DbSchedulerBinaryEventData() {
        // no-args constructor needed for deserialization
    }

    /**
     * Creates a new {@code DbSchedulerBinaryEventData} from the stored form of a scheduled event.
     *
     * @param serializedPayload  the stored payload of the event
     * @param payloadClass       the type name of the payload
     * @param revision           the revision of the payload type, if any
     * @param serializedMetadata the stored metadata of the event, if any
     */
    public DbSchedulerBinaryEventData(byte[] serializedPayload,
                                      String payloadClass,
                                      @Nullable String revision,
                                      byte @Nullable [] serializedMetadata) {
        this.p = serializedPayload;
        this.c = payloadClass;
        this.r = revision;
        this.m = serializedMetadata;
    }

    /**
     * Converts the given scheduled {@code event} into {@code DbSchedulerBinaryEventData}, as Axon Framework 4
     * stored it: the payload and metadata of an {@link EventMessage}, or the given object as payload without metadata.
     *
     * @param event     the scheduled event or payload
     * @param converter the converter used to convert the payload and metadata
     * @return the {@code DbSchedulerBinaryEventData} of the given event
     */
    static DbSchedulerBinaryEventData serialized(Object event, StoredEventConverter converter) {
        Object payload = event instanceof EventMessage eventMessage ? eventMessage.payload() : event;
        byte @Nullable [] storedMetadata = event instanceof EventMessage eventMessage
                ? converter.toStored(eventMessage.metadata(), byte[].class)
                : null;
        return new DbSchedulerBinaryEventData(
                Objects.requireNonNull(converter.payloadToStored(payload, byte[].class)),
                StoredEventConverter.typeNameOf(payload),
                null,
                storedMetadata
        );
    }

    /**
     * Returns the stored payload of the event.
     *
     * @return the stored payload of the event
     */
    public byte[] getP() {
        return p;
    }

    /**
     * Sets the stored payload of the event.
     *
     * @param p the stored payload of the event
     */
    public void setP(byte[] p) {
        this.p = p;
    }

    /**
     * Returns the type name of the payload.
     *
     * @return the type name of the payload
     */
    public String getC() {
        return c;
    }

    /**
     * Sets the type name of the payload.
     *
     * @param c the type name of the payload
     */
    @SuppressWarnings("unused")
    public void setC(String c) {
        this.c = c;
    }

    /**
     * Returns the revision of the payload type.
     *
     * @return the revision of the payload type, if any
     */
    public @Nullable String getR() {
        return r;
    }

    /**
     * Sets the revision of the payload type.
     *
     * @param r the revision of the payload type, if any
     */
    public void setR(@Nullable String r) {
        this.r = r;
    }

    /**
     * Returns the stored metadata of the event.
     *
     * @return the stored metadata of the event, if any
     */
    public byte @Nullable [] getM() {
        return m;
    }

    /**
     * Sets the stored metadata of the event.
     *
     * @param m the stored metadata of the event, if any
     */
    @SuppressWarnings("unused")
    public void setM(byte @Nullable [] m) {
        this.m = m;
    }

    /**
     * Converts the stored payload back into its class.
     *
     * @param converter the converter used to convert the stored payload
     * @return the payload of the scheduled event, {@code null} if none was stored
     * @throws org.axonframework.eventhandling.scheduling.SchedulingException if the payload class cannot be loaded, or
     *                                                                        the payload cannot be converted
     */
    @Nullable Object payload(StoredEventConverter converter) {
        return converter.payload(c, r, p);
    }

    /**
     * Converts the stored metadata back into {@link Metadata}.
     *
     * @param converter the converter used to convert the stored metadata
     * @return the metadata of the scheduled event, empty if none was stored
     */
    Metadata metadata(StoredEventConverter converter) {
        return m == null ? Metadata.emptyInstance() : converter.metadata(m);
    }

    @Override
    public String toString() {
        return format("DbScheduler event data, serializedPayload: [%s], "
                              + "payloadClass: [%s], "
                              + "revision: [%s], "
                              + "serializedMetadata: [%s]",
                      Arrays.toString(p), c, r, Arrays.toString(m));
    }

    @Override
    public int hashCode() {
        return Objects.hash(Arrays.hashCode(p), c, r, Arrays.hashCode(m));
    }

    @Override
    public boolean equals(@Nullable Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        final DbSchedulerBinaryEventData other = (DbSchedulerBinaryEventData) obj;
        return Arrays.equals(this.p, other.p)
                && Objects.equals(this.c, other.c)
                && Objects.equals(this.r, other.r)
                && Arrays.equals(this.m, other.m);
    }
}
