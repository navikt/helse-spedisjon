# Spedisjon
![Bygg og deploy](https://github.com/navikt/helse-spedisjon/actions/workflows/main-spedisjon-selve.yml/badge.svg)

Tar imot sykepengesøknader fra Team Flex og inntektsmeldinger fra Team Helsearbeidsgiver, lagrer dem og sender dem videre på rapiden, slik at Spleis kan behandle dem.

## Apper

| App | Modul | Hva den gjør |
|---|---|---|
| spedisjon-async | [spedisjon-async](spedisjon-async) | Leser søknader og inntektsmeldinger, beriker søknadene og sender dem videre på rapiden |
| spedisjon | [spedisjon-selve](spedisjon-selve) | Lagrer dokumentene og gir andre apper tilgang til dem over HTTP |
| spedisjon-opprydding-dev | [spedisjon-opprydding-dev](spedisjon-opprydding-dev) | Sletter dokumentene til testpersoner i dev |

## Hva appene gjør

spedisjon-async lagrer hvert dokument i spedisjon og sender det videre på rapiden. Samme dokument sendes bare én gang, selv om det kommer inn flere ganger. Søknadene får med fødselsdato, eventuell dødsdato, aktør-id og historiske identer før de sendes videre. Fremtidige søknader sendes videre som nye søknader. Søknader av typer som Spleis ikke behandler, blir bare logget.

spedisjon tar vare på originaldokumentene, slik at andre apper kan hente dem senere.

## Integrasjoner

### spedisjon-async

- **Mottar** søknader fra Team Flex på `flex.sykepengesoknad` og inntektsmeldinger fra Team Helsearbeidsgiver på `helsearbeidsgiver.privat-sykepenger-inntektsmelding`.
- **Henter** personopplysninger og identer fra Speed.
- **Lagrer** dokumentene i spedisjon.
- **Sender** søknadene og inntektsmeldingene på rapiden. Spleis behandler dem.

### spedisjon

- **Mottar** nye dokumenter fra spedisjon-async.
- **Svarer** med lagrede dokumenter til blant andre Sporbar, Spaghet, sparkel-arbeidsgiver, sp-rettighetskategori, sp-sykepengegrunnlag og sp-avslagsdager.

### spedisjon-opprydding-dev

Kjører bare i dev.

- **Mottar** beskjed fra rapiden når en testperson skal slettes.
- **Sletter** dokumentene til personen i databasen til spedisjon.

## Overvåking

Det går varsel til Slack hvis det kommer mistenkelig få søknader eller inntektsmeldinger i arbeidstiden. Da er det lurt å høre med Team Flex eller Team Helsearbeidsgiver om noe har gått galt hos dem. Reglene ligger i [`.nais/sendt-soknad-alert.yaml`](.nais/sendt-soknad-alert.yaml) og [`.nais/inntektsmelding-alert.yaml`](.nais/inntektsmelding-alert.yaml).

## Henvendelser
Spørsmål knyttet til koden eller prosjektet kan stilles som issues her på GitHub.

### For NAV-ansatte
Interne henvendelser kan sendes via Slack i kanalen #område-helse.

> spedisjon m1 (fra italiensk, av latin; se ekspedere; av foreldet spedere) det å motta og sende varer, sørge for
omlasting, tollklarering og lignende for andres regning