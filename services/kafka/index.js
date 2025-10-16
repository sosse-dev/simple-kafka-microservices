import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "kafka-service",
  brokers: ["localhost:9094"], // pakai 9094, karena ini gak perlu masuk docker
});

const admin = kafka.admin();

const run = async () => {
  try {
    await admin.connect();
    console.log("Connected to Kafka");

    await admin.createTopics({
      topics: [
        { topic: "payment-successfull" },
        { topic: "order-successfull" },
      ],
    });

    console.log("Topics created successfully");
  } catch (err) {
    console.error("Error creating topics:", err);
  } finally {
    await admin.disconnect();
  }
};

run();
