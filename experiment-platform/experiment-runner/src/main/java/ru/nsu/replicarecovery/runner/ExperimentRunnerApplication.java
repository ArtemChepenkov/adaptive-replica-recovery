package ru.nsu.replicarecovery.runner;

import java.nio.file.Path;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.boot.convert.DurationStyle;
import ru.nsu.replicarecovery.runner.lab.LabController;
import ru.nsu.replicarecovery.runner.lab.DockerLabController;
import ru.nsu.replicarecovery.runner.lifecycle.RestartRecovery;
import ru.nsu.replicarecovery.runner.lifecycle.ExperimentCoordinator;
import ru.nsu.replicarecovery.runner.results.ExperimentResultStore;
import ru.nsu.replicarecovery.runner.results.FileExperimentResultStore;

@SpringBootApplication
public class ExperimentRunnerApplication {
  public static void main(String[] args) {
    SpringApplication.run(ExperimentRunnerApplication.class, args);
  }

  @Bean
  ExperimentResultStore experimentResultStore(@Value("${runner.results-directory:../results}") String root,
      @Value("${runner.load-results-directory:}") String loadRoot) {
    return new FileExperimentResultStore(Path.of(root), Clock.systemUTC(),
        loadRoot.isBlank() ? Path.of(root).resolve("load") : Path.of(loadRoot));
  }

  @Bean
  @Profile("!test-lab")
  @ConditionalOnMissingBean(LabController.class)
  LabController dockerLabController(@Value("${runner.project-directory:..}") String project,
      @Value("${runner.lab-command-timeout:3m}") String timeout) {
    return new DockerLabController(Path.of(project), DurationStyle.detectAndParse(timeout));
  }

  @Bean
  SmartInitializingSingleton recoverInterruptedExperiments(ExperimentResultStore store, ExperimentCoordinator coordinator) {
    return () -> {
      new RestartRecovery(store, coordinator::reset).recover();
      // A FAILED run is terminal, but an unsuccessful cleanup is not a ready lab.
      // Reverify it on every boot without rewriting the immutable old result.
      boolean unverified = store.list().stream().filter(record -> record.terminal())
          .anyMatch(record -> !store.summary(record.id()).cleanup().success());
      if (unverified && !coordinator.reset().success()) {
        throw new IllegalStateException("previous cleanup is still unverified; reset required");
      }
    };
  }
}
