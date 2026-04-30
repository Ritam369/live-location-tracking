import {Kafka} from 'kafkajs'

export const kafkaClient = new Kafka({
    clientId: "ritamsClients",
    brokers: ["localhost:9092"] 
})