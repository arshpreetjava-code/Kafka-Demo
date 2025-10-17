package com.kafka.receiver.kafka.event;

import lombok.*;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class DeliveryEvent {
    private String messageId;
    private String status;
}
