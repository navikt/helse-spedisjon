package no.nav.helse.spedisjon.api

import java.util.*
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

internal class DuplikateMeldingerTest {
    private val meldingDao = MeldingDao(Database.dataSource)

    @BeforeEach
    fun setup() {
        Database.tøm()
    }

    @Test
    fun `duplikat inntektsmelding slipper ikke igjennom`() {
        val duplikatnøkkel = "unik nøkkel"
        val im1 =
            NyMeldingDto(
                type = "inntektsmelding",
                fnr = "123",
                eksternDokumentId = UUID.randomUUID(),
                duplikatkontroll = duplikatnøkkel,
                jsonBody = "{}"
            )
        val im2 =
            NyMeldingDto(
                type = "inntektsmelding",
                fnr = "567",
                eksternDokumentId = UUID.randomUUID(),
                duplikatkontroll = duplikatnøkkel,
                jsonBody = "{}"
            )
        assertEquals(MeldingDao.Resultat.Utfall.BLE_LAGRET_NÅ, meldingDao.leggInn(im1).utfall)
        assertEquals(MeldingDao.Resultat.Utfall.HENTET_EKSISTERENDE, meldingDao.leggInn(im2).utfall)
    }
}
