plugins {
    id("partitioninglab.java-conventions")
    application
}

description = "Experimentos da série Kafka: testes de componente com Kafka 4.4 e a app Spring do episódio 7"

application {
    mainClass = "com.partitioninglab.series.retry.RetryApplication"
}

// BOM próprio, sem o plugin do Boot: a série usa o Spring Kafka 4.2.1 e o Kafka 4.4, e o experimento de
// particionamento continua nas versões dele
val springBootBom = "org.springframework.boot:spring-boot-dependencies:4.2.1"
val kafkaVersion = "4.4.0"

configurations.configureEach {
    resolutionStrategy.force("org.apache.kafka:kafka-clients:$kafkaVersion")
}

dependencies {
    implementation(platform(springBootBom))
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.apache.kafka:kafka-clients:$kafkaVersion")

    testComponentImplementation("org.springframework.boot:spring-boot-starter-test")
    testComponentImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testComponentImplementation("org.testcontainers:testcontainers-kafka")
    testComponentImplementation("org.testcontainers:testcontainers-postgresql")
    testComponentImplementation("org.postgresql:postgresql")
    testComponentRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.named<Test>("testComponent") {
    // Um Kafka por classe: rodar classes em paralelo não faz uma disputar o broker da outra
    maxParallelForks = 3
    // Cada teste grava aqui o que observou; scripts/series/collect-evidence.sh copia para docs/experiments/evidence
    val evidence = layout.buildDirectory.dir("evidence")
    outputs.dir(evidence).withPropertyName("evidence")
    systemProperty("evidence.dir", evidence.get().asFile.path)
    // Sobra de uma execução anterior não pode passar por evidência desta
    doFirst { evidence.get().asFile.deleteRecursively() }
}
