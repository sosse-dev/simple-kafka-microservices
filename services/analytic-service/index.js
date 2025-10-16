import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9094"], // Changed from 178.18.0.3:9094
});

const consumer = kafka.consumer({ groupId: "analytic-service" }); // Changed from producer to consumer

const run = async () => {
  try {
    await consumer.connect();
    await consumer.subscribe({
      topic: ["payment-successfull", "order-successfull", "email-successfull"],
      fromBeginning: true,
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        switch (topic) {
          case "payment-successfull":
            {
              const value = message.value.toString();
              const { userId, cart } = JSON.parse(value); // Changed from JSON.stringify to JSON.parse
              const totalNumber = cart
                .reduce((acc, item) => acc + item.price, 0)
                .toFixed(2);
              console.log(
                `Analytic consumer: User ${userId} paid ${totalNumber}`
              );
            }

            break;
          case "order-successfull":
            {
              const value = message.value.toString();
              const { userId, orderId } = JSON.parse(value); // Changed from JSON.stringify to JSON.parse

              console.log(
                `Analytic consumer: OrderId: ${orderId} created for user Id ${userId}`
              );
            }

            break;

          case "email-successfull":
            {
              const value = message.value.toString();
              const { userId, emailId } = JSON.parse(value); // Changed from JSON.stringify to JSON.parse

              console.log(
                `Analytic consumer: EmailId: ${emailId} userId: ${userId}`
              );
            }

            break;

          default:
            break;
        }

        const value = message.value.toString();
        const { userId, cart } = JSON.parse(value); // Changed from JSON.stringify to JSON.parse
        const totalNumber = cart
          .reduce((acc, item) => acc + item.price, 0)
          .toFixed(2);
        console.log(`Analytic consumer: User ${userId} paid ${totalNumber}`);
      },
    });
  } catch (error) {
    console.log(error);
  }
};

run();
