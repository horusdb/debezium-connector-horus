package io.github.horusdb.debezium;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;

import io.debezium.config.Configuration;
import io.debezium.connector.common.RelationalBaseSourceConnector;
import io.github.horusdb.horus.changestream.v1.Start;
import io.github.horusdb.horus.changestream.v1.StreamRequest;
import io.grpc.StatusRuntimeException;

/** Writes the changes of a Horus cluster's tables to Kafka. */
public final class HorusConnector extends RelationalBaseSourceConnector {

    private Map<String, String> properties;

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    public void start(Map<String, String> properties) {
        this.properties = Map.copyOf(properties);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return HorusConnectorTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        return List.of(properties); // one stream
    }

    @Override
    public void stop() {
    }

    @Override
    public ConfigDef config() {
        return HorusConnectorConfig.configDef();
    }

    @Override
    protected Map<String, ConfigValue> validateAllFields(Configuration config) {
        Map<String, ConfigValue> results = config.validate(HorusConnectorConfig.ALL_FIELDS);
        boolean cert = config.getString(HorusConnectorConfig.TLS_CERT) != null;
        if (cert != (config.getString(HorusConnectorConfig.TLS_KEY) != null)) {
            results.get(cert ? HorusConnectorConfig.TLS_KEY.name() : HorusConnectorConfig.TLS_CERT.name())
                    .addErrorMessage("The client certificate and its key are needed both, or neither");
        }
        return results;
    }

    /** Asks a node for the stream, which it refuses if the user or the tables are wrong. */
    @Override
    protected void validateConnection(Map<String, ConfigValue> results, Configuration configuration) {
        ConfigValue hostname = results.get(HorusConnectorConfig.HOSTNAME.name());
        try {
            HorusConnectorConfig config = new HorusConnectorConfig(configuration);
            ChangeStream.Channels channels = ChangeStream.channels(config);
            StreamRequest request = ChangeStream.request(config, null).toBuilder()
                    .setStart(Start.START_LATEST).build();
            Duration wait = config.getConnectionValidationTimeout().dividedBy(config.hosts().size());
            String problem = "";
            for (String host : config.hosts()) {
                try (ChangeStream stream = new ChangeStream(channels.to(host), config, request)) {
                    if (stream.next(wait) != null) {
                        return;
                    }
                    problem = host + " did not answer";
                }
                catch (StatusRuntimeException e) {
                    problem = host + ": " + e.getStatus().getDescription() + (e.getCause() == null ? "" : ": " + e.getCause().getMessage());
                    if (ChangeStream.isRefusal(e)) {
                        break;
                    }
                }
            }
            hostname.addErrorMessage("Unable to read the change stream: " + problem);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            hostname.addErrorMessage("Interrupted");
        }
        catch (RuntimeException e) {
            hostname.addErrorMessage("Unable to connect: " + e.getMessage());
        }
    }
}
