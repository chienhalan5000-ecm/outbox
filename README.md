# outbox

How an ECM service sends an event: it adds a row to its own table `outbox` in the transaction that changed its data, and the relay
sends the row to Kafka. This repository has all three parts under one version, because they change together: the table, the function
that writes it for NestJS, Go and Laravel, and the relay. Reasons: ADR 0010 and ADR 0025 in `infra/docs/adr`. Only a service that sends
events installs it.

| Part | What it is |
|---|---|
| `migrations/`, `migrate.sh` | The table and its rights. dbmate runs it as `<svc>_migrate`, with a list of its own, `outbox_migrations` |
| `src/index.ts` | `outboxOf('<svc>')` for NestJS with Kysely: gives `addToOutbox(transaction, event)` |
| `outbox.go` | `outbox.Add(ctx, tx, event)` for Go with pgx |
| `php/Outbox.php` | `Outbox::add(...)` for Laravel |
| `relay/` | The program that sends the rows to Kafka: [relay/README.md](relay/README.md). One for all services, a Go module of its own |

## Write an event

Change the aggregate row first and add the event after it, in the same transaction: the lock on that row is what keeps the events of
one aggregate in order. `type` starts with `<svc>.`, for example `pricing.price.changed`; the relay does not send another one, and
TypeScript refuses it. `version` starts at 1, the table refuses a smaller one, and an `aggregate_id` of more than 200 characters.
`event_id` is made here, a `uuidv7` in all three languages: consumers keep it as a primary key.
The app role may insert into `outbox` and not read it, so there is no `RETURNING`. The error of a failed insert can hold the whole
payload, so a service must not log it as it is.

    export const addToOutbox = outboxOf('pricing'); // once per service
    await database.transaction().execute(async (transaction) => {
      const row = await transaction.updateTable('price')...returningAll().executeTakeFirstOrThrow();
      await addToOutbox(transaction, { type: 'pricing.price.changed', aggregateId: row.id, version: row.version, payload });
    });

    outbox.Add(ctx, tx, outbox.Event{Type: "payment.order.paid", AggregateID: id, Version: version, Payload: payload})

    Outbox::add('seller.shop.approved', $shop->id, $shop->version, $payload); // inside DB::transaction

## Install

**NestJS**, from GitHub Packages. `.npmrc` and the token are the same as for `nest-platform`, see its README; the service repo needs read
access to this package too ("Manage Actions access", role Read, on the web only).

    npm install --save-exact @chienhalan5000-ecm/outbox@0.1.2

**Go**, from the git tag. The repo is private, so `go` must skip the public checksum server and read it over SSH:

    export GOPRIVATE=github.com/chienhalan5000-ecm/outbox
    git config --global url.ssh://git@github.com/chienhalan5000-ecm/outbox.insteadOf https://github.com/chienhalan5000-ecm/outbox
    go get github.com/chienhalan5000-ecm/outbox@v0.1.2 && go mod tidy

**Laravel**, from the git tag. `composer.json` of the service:

    "repositories": [{"type": "git", "url": "git@github.com:chienhalan5000-ecm/outbox.git"}],
    "require": {"chienhalan5000-ecm/outbox": "0.1.2"}

Not `"type": "vcs"`: Composer then takes the zip from the GitHub API, which answers 404 without a token. The image needs `git` and an
SSH client.

Go and Composer read this private repo with a deploy key that can only read, and only this repo. The PC has it in
`/opt/ecm/secrets/outbox_key`. A Go service that reads `go-platform` too needs both in `GOPRIVATE`,
separated by a comma, and one key and one host alias per repo (ADR 0026). For
Composer, during `composer install` only:

    GIT_SSH_COMMAND="ssh -i <key file> -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=<known_hosts>"

In CI the key is the secret `OUTBOX_KEY` of the service repo, stored for Actions and for Dependabot, and goes to the shared
workflows as `outbox_key` (`infra/ci/README.md`).

## Run the migrations

`migrate.sh` needs dbmate and `DATABASE_URL` with the role `<svc>_migrate`. It comes with the installed package, so the table and the write
function always have the same version. The outbox first, then the migrations of the service, in the `migrate` image and in the tests:

    sh node_modules/@chienhalan5000-ecm/outbox/migrate.sh        # NestJS
    sh vendor/chienhalan5000-ecm/outbox/migrate.sh               # Laravel
    sh "$(go list -m -f '{{.Dir}}' github.com/chienhalan5000-ecm/outbox)/migrate.sh"    # Go

A database that already has the table from a copied migration stops with `relation "outbox" already exists`, and nothing is lost. It needs
the list first, once, as `<svc>_migrate`. After that error the list exists already, but is empty and still open to the app role; start with
the third line then:

    CREATE TABLE IF NOT EXISTS outbox_migrations (LIKE schema_migrations INCLUDING ALL);
    ALTER TABLE outbox_migrations RENAME CONSTRAINT schema_migrations_version_not_null TO outbox_migrations_version_not_null;
    INSERT INTO outbox_migrations VALUES ('20261224000002');
    REVOKE ALL ON outbox_migrations FROM PUBLIC, <svc>_app;

## Change the table

1. Add a file to `migrations/`. Never change one that is in a release: dbmate does not run it again. `test/run.sh check` compares with the
   last tag.
2. **A new column allows NULL or has a default.** While a service is deployed, its old version still writes into the new table. `check` runs the
   write functions of the last release against the table of this one.
3. Give the app role the right on the new column in the same file: `GRANT INSERT (<column>)`.
4. Remove a column one release after the last function that writes it.
5. The databases have different versions for a while. The relay uses a new column only when every service has it.

## Release

1. In the pull request raise `version`: `test/run.sh npm version 0.1.2 --no-git-tag-version`. While it starts with 0, the second number is for a
   change that a service has to react to, the third for everything else.
2. After the merge tag that commit: `git fetch origin && git tag -a v0.1.2 -m "What changed" origin/main && git push origin v0.1.2`. CI runs
   the tests again and publishes the npm package. Go and Composer read the tag.
3. Every service takes it by a pull request of its own. The relay is built from the folder on the PC: copy it there and run
   `./ecm up relay`.

Never move a tag, and a published version cannot be published again: a mistake gets a new number.

## Test

Docker is enough, on the PC:

    test/run.sh up
    ../infra/ci/go/check.sh             # format, vet, staticcheck, go.mod, known vulnerabilities of both Go modules, as in CI
    test/run.sh check                   # npm and Composer, write functions, the step to a new release; 20 s
    test/run.sh go test -race ./...     # the relay, with real PostgreSQL and Kafka; about 4 minutes
    test/run.sh npm run format          # and: test/run.sh composer exec pint php test/php
    test/run.sh down
