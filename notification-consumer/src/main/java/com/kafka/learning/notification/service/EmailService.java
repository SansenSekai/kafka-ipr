package com.kafka.learning.notification.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Map;

/**
 * Service for sending email notifications.
 * Currently a stub - implement actual email sending logic.
 */
@Service
@Slf4j
public class EmailService {

    /**
     * Send an email using a template.
     *
     * @param recipientEmail recipient's email address
     * @param templateId     email template identifier
     * @param templateData   data to populate the template
     */
    public void sendEmail(String recipientEmail, String templateId, Map<String, Object> templateData) {
        log.info("Sending email to: {}, template: {}", recipientEmail, templateId);

        // TODO: Implement actual email sending logic using:
        // - Spring Mail with JavaMailSender
        // - Template engine (Thymeleaf/Freemarker) for email body
        // - Retry logic with exponential backoff

        // Simulate processing time
        simulateProcessing();

        log.info("Email sent successfully to: {}", recipientEmail);
    }

    /**
     * Validate email address format.
     */
    public boolean isValidEmail(String email) {
        return email != null && email.matches("^[A-Za-z0-9+_.-]+@(.+)$");
    }

    private void simulateProcessing() {
        try {
            Thread.sleep(100); // Simulate network latency
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

