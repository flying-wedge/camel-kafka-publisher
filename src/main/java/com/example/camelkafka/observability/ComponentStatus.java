package com.example.camelkafka.observability;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * Health state of one observable component.
 *
 * <p>The dashboard renders these entries as a component status table and the
 * admin observability endpoint returns them as JSON.</p>
 */
@Schema(name = "ComponentStatus", description = "Health state of one observable component")
public class ComponentStatus {

    /** Component name, for example {@code camel} or {@code kafka}. */
    @Schema(description = "Component name", example = "camel")
    private String name;

    /** Component state, normally {@code UP}, {@code DEGRADED} or {@code DOWN}. */
    @Schema(description = "Component state", example = "UP", allowableValues = {"UP", "DEGRADED", "DOWN"})
    private String status;

    /** Human-readable explanation of the state. */
    @Schema(description = "Human-readable state detail", example = "status=Started, routes=2")
    private String detail;

    /**
     * Creates an empty status entry for Jackson.
     */
    public ComponentStatus() {
    }

    /**
     * Creates a populated status entry.
     *
     * @param name component name
     * @param status component state
     * @param detail explanation of the state
     */
    public ComponentStatus(String name, String status, String detail) {
        this.name = name;
        this.status = status;
        this.detail = detail;
    }

    /**
     * Returns the component name.
     *
     * @return component name
     */
    public String getName() {
        return name;
    }

    /**
     * Sets the component name.
     *
     * @param name component name
     */
    public void setName(String name) {
        this.name = name;
    }

    /**
     * Returns the component state.
     *
     * @return component state
     */
    public String getStatus() {
        return status;
    }

    /**
     * Sets the component state.
     *
     * @param status component state
     */
    public void setStatus(String status) {
        this.status = status;
    }

    /**
     * Returns the state explanation.
     *
     * @return state explanation
     */
    public String getDetail() {
        return detail;
    }

    /**
     * Sets the state explanation.
     *
     * @param detail state explanation
     */
    public void setDetail(String detail) {
        this.detail = detail;
    }
}
