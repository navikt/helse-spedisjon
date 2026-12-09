package no.nav.helse.spedisjon.api

import java.util.*
import javax.sql.DataSource
import kotliquery.queryOf
import kotliquery.sessionOf
import org.intellij.lang.annotations.Language
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class MeldingDaoTest {
    @Test
    fun `hente meldinger - tom liste`() =
        databaseTest {
            val dao = MeldingDao(it)
            assertEquals(emptyList<Any>(), dao.hentMeldinger(emptyList()))
        }

    @Test
    fun `hente meldinger`() =
        databaseTest {
            val dao = MeldingDao(it)
            val nyMeldingDto =
                NyMeldingDto(
                    type = "ny_søknad",
                    fnr = "fnr",
                    eksternDokumentId = UUID.randomUUID(),
                    duplikatkontroll = "unik_nøkkel",
                    jsonBody = "{}"
                )
            val result = dao.leggInn(nyMeldingDto)
            val actual = dao.hentMeldinger(listOf(result.internId)).single()
            assertEquals(
                MeldingDto(
                    type = nyMeldingDto.type,
                    fnr = nyMeldingDto.fnr,
                    internDokumentId = result.internId,
                    eksternDokumentId = nyMeldingDto.eksternDokumentId,
                    duplikatkontroll = nyMeldingDto.duplikatkontroll.padEnd(128, ' '),
                    jsonBody = nyMeldingDto.jsonBody,
                    aliaser = emptyList()
                ),
                actual
            )
        }

    @Test
    fun `hente flere meldinger i samme kall`() =
        databaseTest {
            val dao = MeldingDao(it)
            val første = dao.leggInn(lagNyMelding()).internId
            val andre = dao.leggInn(lagNyMelding()).internId
            dao.leggInn(lagNyMelding())

            val actual = dao.hentMeldinger(listOf(første, andre))

            assertEquals(setOf(første, andre), actual.map { melding -> melding.internDokumentId }.toSet())
        }

    @Test
    fun `ukjente ID-er gir ingen meldinger`() =
        databaseTest {
            val dao = MeldingDao(it)
            val kjent = dao.leggInn(lagNyMelding()).internId

            val actual = dao.hentMeldinger(listOf(UUID.randomUUID(), kjent, UUID.randomUUID()))

            assertEquals(listOf(kjent), actual.map { melding -> melding.internDokumentId })
        }

    @Test
    fun `hente melding på en alias-ID gir meldingen med hoved-ID-en`() =
        databaseTest {
            val dao = MeldingDao(it)
            val nyMelding = lagNyMelding()
            val hovedId = dao.leggInn(nyMelding).internId
            val alias = leggTilAlias(it, hovedId)

            val actual = dao.hentMeldinger(listOf(alias)).single()

            assertEquals(hovedId, actual.internDokumentId)
            assertEquals(nyMelding.eksternDokumentId, actual.eksternDokumentId)
        }

    @Test
    fun `hoved-ID og alias for samme melding i samme kall gir meldingen to ganger`() =
        databaseTest {
            val dao = MeldingDao(it)
            val hovedId = dao.leggInn(lagNyMelding()).internId
            val alias = leggTilAlias(it, hovedId)

            val actual = dao.hentMeldinger(listOf(hovedId, alias))

            assertEquals(listOf(hovedId, hovedId), actual.map { melding -> melding.internDokumentId })
        }

    @Test
    fun `aliaser gir alle alias-ID-ene uansett hvilken ID meldingen hentes med`() =
        databaseTest {
            val dao = MeldingDao(it)
            val hovedId = dao.leggInn(lagNyMelding()).internId
            val aliaser = listOf(leggTilAlias(it, hovedId), leggTilAlias(it, hovedId))

            (listOf(hovedId) + aliaser).forEach { id ->
                assertEquals(aliaser, dao.hentMeldinger(listOf(id)).single().aliaser)
            }
        }

    @Test
    fun `hente mange meldinger i samme kall`() =
        databaseTest {
            val dao = MeldingDao(it)
            val ider = (1..200).map { _ -> dao.leggInn(lagNyMelding()).internId }

            val actual = dao.hentMeldinger(ider)

            assertEquals(ider.toSet(), actual.map { melding -> melding.internDokumentId }.toSet())
        }

    private fun lagNyMelding() =
        NyMeldingDto(
            type = "inntektsmelding",
            fnr = "fnr",
            eksternDokumentId = UUID.randomUUID(),
            duplikatkontroll = UUID.randomUUID().toString(),
            jsonBody = "{}"
        )

    private fun leggTilAlias(
        dataSource: DataSource,
        hovedId: UUID
    ): UUID {
        val alias = UUID.randomUUID()

        @Language("PostgreSQL")
        val stmt = "insert into melding_alias(melding_id, intern_dokument_id) select id, :alias from melding where intern_dokument_id = :hovedId"
        sessionOf(dataSource).use { session ->
            session.run(queryOf(stmt, mapOf("alias" to alias, "hovedId" to hovedId)).asUpdate)
        }
        return alias
    }

    private fun databaseTest(testblokk: (DataSource) -> Unit) {
        Database.tøm()
        testblokk(Database.dataSource)
    }
}
