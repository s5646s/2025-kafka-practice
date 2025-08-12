plugins {
    java
    id("com.github.johnrengelman.shadow") version "8.1.1" apply false
}

allprojects {
    repositories {
        mavenCentral()
    }
    group = "com.example"
    version = "0.1.0"
}

subprojects {
    apply(plugin = "java")
    apply(plugin = "com.github.johnrengelman.shadow")

    java {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(17))
        }
    }

    tasks.withType<JavaCompile> {
        options.release.set(17)
    }

    dependencies {
        implementation(platform(libs.flink.bom))
        implementation(libs.flink.streaming)
        implementation(libs.flink.clients)
        implementation(libs.flink.table.api)
        implementation(libs.flink.table.runtime)
        implementation(libs.slf4j)
    }

    tasks.withType<com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar> {
        archiveClassifier.set("all")
        mergeServiceFiles()
    }
}
