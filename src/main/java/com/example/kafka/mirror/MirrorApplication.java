package com.example.kafka.mirror;

import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;

@SpringBootApplication
public class MirrorApplication {
    @Value("${source-kafka.topic.name}")
    private String sourceTopicName;

    @Value("${target-kafka.topic.name}")
    private String targetTopicName;

    private static final Logger LOG = LoggerFactory.getLogger(MirrorApplication.class);

    // source
    NewTopic sourceTopic() {
        return TopicBuilder.name(sourceTopicName)
                .partitions(10)
                .replicas(1)
                .build();
    }

    @Autowired
    private KafkaAdmin sourceKafkaAdmin;

    public void createSourceTopic() {
        sourceKafkaAdmin.createOrModifyTopics(sourceTopic());
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @KafkaListener(
            topics = "${source-kafka.topic.name}",
            groupId = "${source-kafka.group.id}",
            containerFactory = "sourceListenerContainerFactory"
    )
    public void sourceListener(String message) {
        System.out.println(sourceTopicName + " message: " + message);
        LOG.info("{} message: {}", sourceTopicName, message);
        kafkaTemplate.send(targetTopicName, "message from " + sourceTopicName + ": " + message);
    }


    // target
    NewTopic targetTopic() {
        return TopicBuilder.name(targetTopicName)
                .partitions(10)
                .replicas(1)
                .build();
    }

    @Autowired
    private KafkaAdmin targetKafkaAdmin;

    public void createTargetTopic() {
        targetKafkaAdmin.createOrModifyTopics(targetTopic());
    }

    @KafkaListener(
            topics = "${target-kafka.topic.name}",
            groupId = "${target-kafka.group.id}",
            containerFactory = "targetListenerContainerFactory"
    )
    public void targetListener(String message) {
        System.out.println(targetTopicName + " message: " + message);
        LOG.info("{} message: {}", targetTopicName, message);
    }



    public static void main(String[] args) {
        SpringApplication.run(MirrorApplication.class, args);
    }

    // auto called by Spring
    @PostConstruct
    public void createTopics() {
        createSourceTopic();
        createTargetTopic();
    }
}
