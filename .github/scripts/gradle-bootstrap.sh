#!/usr/bin/env bash
set -euo pipefail

log=$(mktemp)
trap 'rm -f "$log"' EXIT
case "$(uname -s)" in
    MSYS*|MINGW*|CYGWIN*) wrapper=./gradlew.bat ;;
    *) wrapper=./gradlew ;;
esac

if "$wrapper" printJavaVersion --console=plain > "$log" 2>&1; then
    cat "$log"
    exit 0
else
    status=$?
fi

cat "$log"
if ! grep -Eq 'https://repo\.maven\.apache\.org/.*Received status code 429 from server' "$log"; then
    exit "$status"
fi

echo "::warning::Maven Central rate-limited the Gradle bootstrap. Retrying with the Google-hosted Central mirror."
gradle_home="${GRADLE_USER_HOME:-$HOME/.gradle}"
if [[ "$wrapper" == ./gradlew.bat ]]; then
    gradle_home=$(cygpath -u "$gradle_home")
fi
mkdir -p "$gradle_home/init.d"
cp .github/scripts/central-mirror.gradle "$gradle_home/init.d/polypheny-central.gradle"
"$wrapper" printJavaVersion --console=plain
