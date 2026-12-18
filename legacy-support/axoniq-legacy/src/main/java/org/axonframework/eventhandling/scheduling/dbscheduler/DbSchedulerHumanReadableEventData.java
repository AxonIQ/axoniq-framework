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
import java.util.Objects;

import static java.lang.String.format;

/**
 * Pojo holding a scheduled event for the task created by
 * {@link DbSchedulerEventScheduler#humanReadableTask(java.util.function.Supplier)}, in text form, optimized for
 * readability. It is stored by the {@link com.github.kagkarlsson.scheduler.serializer.Serializer} of the db-scheduler
 * {@link com.github.kagkarlsson.scheduler.Scheduler}, best a JSON serializer for this pojo. The payload and metadata it
 * holds are converted with the {@link org.axonframework.conversion.Converter} of the
 * {@link DbSchedulerEventScheduler}.
 * <p>
 * The field names and the {@code serialVersionUID} are those of Axon Framework 4.13, so that both versions read each
 * other's tasks.
 *
 * @author Gerard Klijs
 * @since 4.8.0
 */
public class DbSchedulerHumanReadableEventData implements Serializable {

    /**
     * The value Java serialization computed for the Axon Framework 4.13 version of this class, which declared none.
     */
    @Serial
    private static final long serialVersionUID = 5479686302073166009L;

    private String serializedPayload;
    private String payloadClass;
    private @Nullable String revision;
    private @Nullable String serializedMetadata;

    @SuppressWarnings({"NotNullFieldNotInitialized", "unused"})
    DbSchedulerHumanReadableEventData() {
        // no-args constructor needed for deserialization
    }

    /**
     * Creates a new {@code DbSchedulerHumanReadableEventData} from the stored form of a scheduled event.
     *
     * @param serializedPayload  the stored payload of the event
     * @param payloadClass       the type name of the payload
     * @param revision           the revision of the payload type, if any
     * @param serializedMetadata the stored metadata of the event, if any
     */
    public DbSchedulerHumanReadableEventData(String serializedPayload,
                                             String payloadClass,
                                             @Nullable String revision,
                                             @Nullable String serializedMetadata) {
        this.serializedPayload = serializedPayload;
        this.payloadClass = payloadClass;
        this.revision = revision;
        this.serializedMetadata = serializedMetadata;
    }

    /**
     * Converts the given scheduled {@code event} into {@code DbSchedulerHumanReadableEventData}, as Axon Framework 4
     * stored it: the payload and metadata of an {@link EventMessage}, or the given object as payload without metadata.
     *
     * @param event     the scheduled event or payload
     * @param converter the converter used to convert the payload and metadata
     * @return the {@code DbSchedulerHumanReadableEventData} of the given event
     */
    static DbSchedulerHumanReadableEventData serialized(Object event, StoredEventConverter converter) {
        Object payload = event instanceof EventMessage eventMessage ? eventMessage.payload() : event;
        @Nullable String storedMetadata = event instanceof EventMessage eventMessage
                ? converter.toStored(eventMessage.metadata(), String.class)
                : null;
        return new DbSchedulerHumanReadableEventData(
                Objects.requireNonNull(converter.payloadToStored(payload, String.class)),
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
    public String getSerializedPayload() {
        return serializedPayload;
    }

    /**
     * Sets the stored payload of the event.
     *
     * @param serializedPayload the stored payload of the event
     */
    public void setSerializedPayload(String serializedPayload) {
        this.serializedPayload = serializedPayload;
    }

    /**
     * Returns the type name of the payload.
     *
     * @return the type name of the payload
     */
    public String getPayloadClass() {
        return payloadClass;
    }

    /**
     * Sets the type name of the payload.
     *
     * @param payloadClass the type name of the payload
     */
    @SuppressWarnings("unused")
    public void setPayloadClass(String payloadClass) {
        this.payloadClass = payloadClass;
    }

    /**
     * Returns the revision of the payload type.
     *
     * @return the revision of the payload type, if any
     */
    public @Nullable String getRevision() {
        return revision;
    }

    /**
     * Sets the revision of the payload type.
     *
     * @param revision the revision of the payload type, if any
     */
    public void setRevision(@Nullable String revision) {
        this.revision = revision;
    }

    /**
     * Returns the stored metadata of the event.
     *
     * @return the stored metadata of the event, if any
     */
    public @Nullable String getSerializedMetadata() {
        return serializedMetadata;
    }

    /**
     * Sets the stored metadata of the event.
     *
     * @param serializedMetadata the stored metadata of the event, if any
     */
    @SuppressWarnings("unused")
    public void setSerializedMetadata(@Nullable String serializedMetadata) {
        this.serializedMetadata = serializedMetadata;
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
        return converter.payload(payloadClass, revision, serializedPayload);
    }

    /**
     * Converts the stored metadata back into {@link Metadata}.
     *
     * @param converter the converter used to convert the stored metadata
     * @return the metadata of the scheduled event, empty if none was stored
     */
    Metadata metadata(StoredEventConverter converter) {
        return serializedMetadata == null ? Metadata.emptyInstance() : converter.metadata(serializedMetadata);
    }

    @Override
    public String toString() {
        return format("DbScheduler event data, serializedPayload: [%s], "
                              + "payloadClass: [%s], "
                              + "revision: [%s], "
                              + "serializedMetadata: [%s]",
                      serializedPayload, payloadClass, revision, serializedMetadata);
    }

    @Override
    public int hashCode() {
        return Objects.hash(serializedPayload, payloadClass, revision, serializedMetadata);
    }

    @Override
    public boolean equals(@Nullable Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        final DbSchedulerHumanReadableEventData other = (DbSchedulerHumanReadableEventData) obj;
        return Objects.equals(this.serializedPayload, other.serializedPayload)
                && Objects.equals(this.payloadClass, other.payloadClass)
                && Objects.equals(this.revision, other.revision)
                && Objects.equals(this.serializedMetadata, other.serializedMetadata);
    }
}
