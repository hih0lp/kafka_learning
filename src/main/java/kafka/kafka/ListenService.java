package kafka.kafka;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class ListenService {

    @KafkaListener(topics = "weather-topic")
    public void getWeather(DTO dto){
        log.info("Visibility " +  dto.getVisibility());
    }
}
