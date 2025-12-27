package com.kafka.learning.audit.repository;

import com.kafka.learning.audit.entity.ProcessedOffset;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface ProcessedOffsetRepository extends JpaRepository<ProcessedOffset, Long> {

    /**
     * Find offset for specific partition.
     */
    Optional<ProcessedOffset> findByConsumerGroupAndTopicAndPartitionId(
            String consumerGroup, String topic, int partitionId);

    /**
     * Update offset atomically (upsert).
     */
    @Modifying
    @Query(value = """
        MERGE INTO processed_offsets (consumer_group, topic, partition_id, last_offset, updated_at)
        KEY (consumer_group, topic, partition_id)
        VALUES (:consumerGroup, :topic, :partitionId, :offset, CURRENT_TIMESTAMP)
        """, nativeQuery = true)
    void upsertOffset(String consumerGroup, String topic, int partitionId, long offset);

    /**
     * Get last processed offset for partition.
     */
    @Query("SELECT p.lastOffset FROM ProcessedOffset p " +
           "WHERE p.consumerGroup = :consumerGroup AND p.topic = :topic AND p.partitionId = :partitionId")
    Optional<Long> findLastOffset(String consumerGroup, String topic, int partitionId);
}

