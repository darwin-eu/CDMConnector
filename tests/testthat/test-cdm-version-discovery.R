test_that("cdmFromCon discovers tables after determining the CDM version", {
  skip_if_not_installed("duckdb")
  con <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  tables <- unique(spec_cdm_field[["5.4"]]$cdmTableName)
  execute_ddl(con, "main", cdm_version = "5.4", tables = tables)
  DBI::dbExecute(con, "INSERT INTO cdm_source (cdm_version) VALUES ('v5.4.1')")

  cdm <- cdmFromCon(con, "main", cdmName = "test")
  expect_equal(omopgenerics::cdmVersion(cdm), "5.4")
  expect_true(all(c("episode", "episode_event") %in% names(cdm)))

  explicit <- cdmFromCon(con, "main", cdmName = "test", cdmVersion = "5.3")
  expect_equal(omopgenerics::cdmVersion(explicit), "5.3")
  expect_false("episode" %in% names(explicit))

  DBI::dbExecute(con, "DELETE FROM cdm_source")
  inferred <- cdmFromCon(con, "main", cdmName = "test")
  # The structure also matches 5.5, but episode was introduced in 5.4.
  expect_equal(omopgenerics::cdmVersion(inferred), "5.4")
  expect_true("episode" %in% names(inferred))
})

test_that("ambiguous version discovery defaults to 5.3 without newer tables", {
  skip_if_not_installed("duckdb")
  con <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  execute_ddl(con, "main", cdm_version = "5.3", tables = c("person", "observation_period"))
  tables <- list(person = dplyr::tbl(con, "person"),
                 observation_period = dplyr::tbl(con, "observation_period"))
  expect_true(is.na(omopgenerics::guessCdmVersion(tables)))
  cdm <- cdmFromCon(con, "main", cdmName = "test")
  expect_equal(omopgenerics::cdmVersion(cdm), "5.3")
})

