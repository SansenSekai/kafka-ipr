package com.kafka.learning.notification.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Map;

/**
 * Service for sending SMS notifications.
 * Currently a stub - implement actual SMS sending logic.
 */
@Service
@Slf4j
public class SmsService {

    /**
     * Send an SMS using a template.
     *
     * @param phoneNumber  recipient's phone number
     * @param templateId   SMS template identifier
     * @param templateData data to populate the template
     */
    public void sendSms(String phoneNumber, String templateId, Map<String, Object> templateData) {
        log.info("Sending SMS to: {}, template: {}", maskPhoneNumber(phoneNumber), templateId);

        // TODO: Implement actual SMS sending logic using:
        // - Twilio, Vonage, or other SMS provider
        // - Rate limiting to avoid provider limits
        // - Retry logic with circuit breaker

        log.info("SMS sent successfully to: {}", maskPhoneNumber(phoneNumber));
    }

    /**
     * Validate phone number format.
     */
    public boolean isValidPhoneNumber(String phoneNumber) {
        return phoneNumber != null && phoneNumber.matches("^\\+?[1-9]\\d{10,14}$");
    }

    /**
     * Mask phone number for logging (privacy).
     */
    private String maskPhoneNumber(String phoneNumber) {
        if (phoneNumber == null || phoneNumber.length() < 4) {
            return "****";
        }
        return "****" + phoneNumber.substring(phoneNumber.length() - 4);
    }
}

