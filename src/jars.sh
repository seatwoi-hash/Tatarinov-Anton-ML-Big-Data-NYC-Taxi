set -eu
mkdir -p .cache/jars
for key in org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar; do
    dest=".cache/jars/${key##*/}"
    if [ ! -f "$dest" ]; then
        curl --fail --silent --show-error --retry 2 -o "$dest.part" "https://repo.maven.apache.org/maven2/$key"
        mv "$dest.part" "$dest"
    fi
done
shasum -a 256 -c jars.sha256
