package com.kafka.learning.events.audit;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.kafka.learning.events.BaseEvent;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import java.util.Map;

/**
 * Event for audit logging purposes.
 * Captures all significant actions in the system for compliance and debugging.
 */
@Data
@SuperBuilder
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
public class AuditEvent extends BaseEvent {

    @NotBlank
    @JsonProperty("action")
    private String action;

    @NotNull
    @JsonProperty("action_type")
    private ActionType actionType;

    @JsonProperty("actor_id")
    private String actorId;

    @JsonProperty("actor_type")
    private ActorType actorType;

    @JsonProperty("resource_type")
    private String resourceType;

    @JsonProperty("resource_id")
    private String resourceId;

    @JsonProperty("old_value")
    private Map<String, Object> oldValue;

    @JsonProperty("new_value")
    private Map<String, Object> newValue;

    @JsonProperty("metadata")
    private Map<String, String> metadata;

    @JsonProperty("ip_address")
    private String ipAddress;

    @JsonProperty("user_agent")
    private String userAgent;

    @NotNull
    @JsonProperty("result")
    private ActionResult result;

    @JsonProperty("error_message")
    private String errorMessage;

    public enum ActionType {
        CREATE,
        READ,
        UPDATE,
        DELETE,
        LOGIN,
        LOGOUT,
        EXPORT,
        IMPORT,
        APPROVE,
        REJECT
    }

    public enum ActorType {
        USER,
        SYSTEM,
        SERVICE,
        SCHEDULER,
        ANONYMOUS
    }

    public enum ActionResult {
        SUCCESS,
        FAILURE,
        PARTIAL
    }
}

