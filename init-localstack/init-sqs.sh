#!/bin/bash
awslocal sqs create-queue --queue-name orders-delivery-queue.fifo --attributes FifoQueue=true,ContentBasedDeduplication=true
echo "SQS FIFO Queue created successfully!"
