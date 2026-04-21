package kafka.kafka;

import jakarta.annotation.PostConstruct;
import lombok.AllArgsConstructor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.RestController;
//import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;



@Slf4j
@RestController
//@AllArgsConstructor
@RequiredArgsConstructor
public class SController {
//    private final HttpClient httpClient =
    private final KafkaTemplate<String, DTO> kafkaTemplate;

    @PostConstruct
    void init(){
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(() -> {
            try {
                HttpClient httpClient = HttpClient.newHttpClient();
                HttpRequest request = HttpRequest.newBuilder(new URI("https://api.openweathermap.org/data/2.5/weather?q=Kazan&appid=8e91761e3d76ecfdbab3ad45c9857033")).build();
                var response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

                var body = response.body();

                ObjectMapper mapper = new ObjectMapper();
                JsonNode root = mapper.readTree(body);

                var dto = new DTO();
                dto.setVisibility(root.path("visibility").asLong());

                log.info("VISIBILITY BEFORE KAFKA: " + dto.getVisibility());

                kafkaTemplate.send("weather-topic", dto);

            } catch (URISyntaxException e) {
                throw new RuntimeException(e);
            } catch (IOException e) {
                throw new RuntimeException(e);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }


        }, 0, 10, TimeUnit.SECONDS);
    }
}
