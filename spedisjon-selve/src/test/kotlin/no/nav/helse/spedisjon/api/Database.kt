package no.nav.helse.spedisjon.api

import javax.sql.DataSource
import no.nav.sykepenger.libs.postgres.TestDatabase

internal object Database {
    private val database = TestDatabase.start().also { it.migrer() }

    val dataSource: DataSource = database.dataSource

    fun tøm() = database.tøm("melding_alias", "melding")
}
