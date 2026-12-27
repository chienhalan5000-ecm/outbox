# PHP for the tests of the write function: the image that seller runs on, with Composer.
FROM dunglas/frankenphp:1.14.2-php8.5.14-trixie@sha256:b4d48156eddb8f24b56b27f19d046745d2b27c7a576f2d762c31d02937361e93
RUN install-php-extensions pdo_pgsql && apt-get update && apt-get install -y --no-install-recommends git unzip && rm -rf /var/lib/apt/lists/*
COPY --from=composer:2.11.4@sha256:e9b7acaf51666397cca0df2e570b7e1bf01a3bb8154737244025b6e215baaa0e /usr/bin/composer /usr/local/bin/composer
USER 10001:10001
