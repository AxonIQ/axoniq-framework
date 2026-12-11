/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.quartz;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.jspecify.annotations.Nullable;

import java.beans.ConstructorProperties;
import java.io.Serial;
import java.util.Objects;

import static java.lang.String.format;

/**
 * {@link ScheduleToken} for events scheduled by the {@link QuartzEventScheduler}, identifying the Quartz job that fires
 * the event.
 * <p>
 * Sagas keep this token in their state, so its class name, {@code serialVersionUID} and Jackson properties are those
 * of Axon Framework 4, which lets Axon Framework 5 nodes cancel events that Axon Framework 4 scheduled.
 *
 * @author Allard Buijze
 * @since 0.7
 */
public class QuartzScheduleToken implements ScheduleToken {

    @Serial
    private static final long serialVersionUID = 7798276124742118925L;

    private final String jobIdentifier;
    private final String groupIdentifier;

    /**
     * Initialize a token for the given {@code jobIdentifier} and {@code groupIdentifier}.
     *
     * @param jobIdentifier   the identifier of the Quartz job
     * @param groupIdentifier the identifier of the group the Quartz job is in
     */
    @JsonCreator
    @ConstructorProperties({"jobIdentifier", "groupIdentifier"})
    public QuartzScheduleToken(@JsonProperty("jobIdentifier") String jobIdentifier,
                               @JsonProperty("groupIdentifier") String groupIdentifier) {
        this.jobIdentifier = jobIdentifier;
        this.groupIdentifier = groupIdentifier;
    }

    /**
     * Returns the identifier of the Quartz job.
     *
     * @return the identifier of the Quartz job
     */
    public String getJobIdentifier() {
        return jobIdentifier;
    }

    /**
     * Returns the identifier of the group the Quartz job is in.
     *
     * @return the identifier of the group the Quartz job is in
     */
    public String getGroupIdentifier() {
        return groupIdentifier;
    }

    @Override
    public String toString() {
        return format("Quartz Schedule token for job [%s] in group [%s]", jobIdentifier, groupIdentifier);
    }

    @Override
    public int hashCode() {
        return Objects.hash(jobIdentifier, groupIdentifier);
    }

    @Override
    public boolean equals(@Nullable Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        final QuartzScheduleToken other = (QuartzScheduleToken) obj;
        return Objects.equals(this.jobIdentifier, other.jobIdentifier)
                && Objects.equals(this.groupIdentifier, other.groupIdentifier);
    }
}
