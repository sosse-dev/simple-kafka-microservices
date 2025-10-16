import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "email-service",
  brokers: ["localhost:9094"], // Changed from 178.18.0.3:9094
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "analytic-service" }); // Changed from producer to consumer

const run = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({
      topic: "order-successfull",
      fromBeginning: true,
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        const { userId, orderId } = JSON.parse(value); // Changed from JSON.stringify to JSON.parse

        // todo: Send email

        const dummyEmailId = "0934902394";
        console.log(`Email consumer sent ${dummyEmailId} userId: ${userId}`);

        await producer.send({
          topic: "email-successfull",
          messages: [
            { value: JSON.stringify({ userId, emailId: dummyEmailId }) },
          ],
        });
      },
    });
  } catch (error) {
    console.log(error);
  }
};

run();
