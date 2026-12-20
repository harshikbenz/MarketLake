#!/usr/bin/env bash
# Print a local driver classpath for engine.py. Refuse partial or changed binaries.
set -euo pipefail
directory="${1:-work/delta-jars}"
mkdir -p "$directory"
cd "$directory"
download() {
    local artifact="$1" checksum="$2" jar="$1-3.3.1.jar"
    if [[ ! -f "$jar" ]]; then
        local relative="io/delta/$artifact/3.3.1/$jar"
        if ! curl --fail --show-error --silent --location --retry 2 --max-time 120 \
                "https://repo.maven.apache.org/maven2/$relative" -o "$jar.part"; then
            echo "Primary Maven download failed. Trying the Google mirror for $jar." >&2
            curl --fail --show-error --silent --location --retry 2 --max-time 120 \
                "https://maven-central.storage-download.googleapis.com/maven2/$relative" -o "$jar.part"
        fi
        # A checksum failure must stop the build, even when the download succeeded.
        printf '%s  %s\n' "$checksum" "$jar.part" | shasum -a 256 --check >&2
        mv "$jar.part" "$jar"
    fi
    printf '%s  %s\n' "$checksum" "$jar" | shasum -a 256 --check >&2
}
download delta-spark_2.12 91562c604eeac59b9548865a4e93d4bf9e70762dd97894e6820395c2d941f710
download delta-storage 5c2fd58a6530a57a0ed67e21cff5f90e2a3148a9cb1d8aac61dc670c4c402357
printf '%s/%s,%s/%s\n' "$PWD" delta-spark_2.12-3.3.1.jar "$PWD" delta-storage-3.3.1.jar
