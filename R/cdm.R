# Copyright 2025 DARWIN EU®
#
# This file is part of CDMConnector
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

#' Create a CDM reference object from a database connection
#'
#' @param con A DBI database connection to a database where an OMOP CDM
#'   instance is located.
#' @param cdmSchema The schema where the OMOP CDM tables are located. Defaults
#'   to NULL.
#' @param writeSchema An optional schema in the CDM database that the user has
#'   write access to.
#' @param vocabularySchema An optional schema where the OMOP vocabulary tables
#'   are located. If NULL, vocabulary tables are expected to be in `cdmSchema`.
#' @param cohortTables A character vector listing the cohort table names to be
#'   included in the CDM object.
#' @param cdmVersion The version of the OMOP CDM. Can be "5.3", "5.4", "5.5" or
#' NULL (default). If NULL we will attempt to automatically determine the cdm
#' version using the cdm_source table and heuristics before selecting tables.
#' If the structure is ambiguous, uses the earliest version that introduced
#' the newest discovered OMOP table, or "5.3" if no tables identify a later
#' version. Set this explicitly when the cdm_source version is missing and the
#' inferred version is not correct.
#' @param cdmName The name of the CDM. If NULL (default) the cdm_source_name
#'.  field in the CDM_SOURCE table will be used.
#' @param achillesSchema An optional schema in the CDM database
#' that contains achilles tables.
#' @param .softValidation Normally the observation period table should not
#' have overlapping observation periods for a single person. If `.softValidation` is `TRUE` the
#' validation check that looks for overlapping observation periods will be skipped.
#' Other analytic packages may break or produce incorrect results if `softValidation` is `TRUE` and
#' the observation period table contains overlapping observation periods.
#'
#' @param writePrefix A prefix that will be added to all tables created in the write_schema. This
#' can be used to create namespace in your database write_schema for your tables.
#'
#' @return A list of dplyr database table references pointing to CDM tables
#'
#' @details
#' cdmFromCon creates a new cdm reference object from a DBI database connection.
#' In addition to the connection the user needs to pass in the schema in the database where the cdm data can
#' be found as well as another schema where the user has write access to create tables. Nearly all
#' downstream analytic packages need the ability to create temporary data in the database so the
#' write_schema is required.
#'
#' Some database systems have the idea of a catalog or a compound schema with two components.
#' See examples below for how to pass in catalogs and schemas.
#'
#' You can also specify a `writePrefix`. This is a short character string that will be added
#' to any tables created in the `writeSchema` effectively a namespace in the schema just for your
#' analysis. If the write_schema is a shared between multiple users setting a unique write_prefix
#' ensures you do not overwrite existing tables and allows you to easily clean up tables by
#' dropping all tables that start with the prefix.
#'
#' @examples
#' \dontrun{
#' library(CDMConnector)
#' con <- DBI::dbConnect(duckdb::duckdb(), eunomiaDir())
#'
#' # minimal example
#' cdm <- cdmFromCon(con,
#'                   cdmSchema = "main",
#'                   writeSchema = "scratch")
#'
#' # write prefix is optional but recommended if write_schema is shared
#' cdm <- cdmFromCon(con,
#'                   cdmSchema = "main",
#'                   writeSchema = "scratch",
#'                   writePrefix = "tmp_")
#'
#' # Some database systems use catalogs or compound schemas.
#' # These can be specified as follows:
#' cdm <- cdmFromCon(con,
#'                   cdmSchema = "catalog.main",
#'                   writeSchema = "catalog.scratch",
#'                   writePrefix = "tmp_")
#'
#' cdm <- cdmFromCon(con,
#'                   cdmSchema = c("my_catalog", "main"),
#'                   writeSchema = c("my_catalog", "scratch"),
#'                   writePrefix = "tmp_")
#'
#' cdm <- cdmFromCon(con,
#'                   cdmSchema = c(catalog = "my_catalog", schema = "main"),
#'                   writeSchema = c(catalog = "my_catalog", schema = "scratch"),
#'                   writePrefix = "tmp_")
#'
#'  DBI::dbDisconnect(con)
#' }
#'
#'
#' @importFrom dplyr all_of matches starts_with ends_with contains
#' @importFrom stats rpois
#' @export
cdmFromCon <- function(con,
                       cdmSchema,
                       writeSchema = NULL,
                       vocabularySchema = NULL,
                       cohortTables = NULL,
                       cdmVersion = NULL,
                       cdmName = NULL,
                       achillesSchema = NULL,
                       .softValidation = FALSE,
                       writePrefix = NULL) {

  # DatabaseConnector DBI connections (from createDbiConnectionDetails) wrap the
  # underlying DBI connection in an S4 object that dbplyr does not recognize.
  # This produces the wrong SQL dialect (e.g. `LIMIT` on SQL Server). Unwrap to
  # the underlying connection so the correct backend is used. (#613)
  if (methods::is(con, "DatabaseConnectorDbiConnection")) {
    con <- con@dbiConnection
  }

  if (!DBI::dbIsValid(con)) {
    cli::cli_abort("The connection is not valid. Is the database connection open?")
  }

  if (dbms(con) == "sqlite") {
    cli::cli_abort("SQLite is not supported by CDMConnector. Please use duckdb instead.")
  }

  if (methods::is(con, "DatatbaseConnectorConnection") && dbms(con) != "postgresql") {
    cli::cli_warn("DatabaseConnector connections on {dbms(con)} are not tested!")
  }

  if (dbms(con) %in% c("oracle")) {
    cli::cli_warn("Oracle database connections are not tested!")
  }

  checkmate::assert_character(cdmName, any.missing = FALSE, len = 1, null.ok = TRUE)
  checkmate::assert_character(cdmSchema, min.len = 1, max.len = 3, any.missing = F)
  checkmate::assert_character(writeSchema, min.len = 1, max.len = 3, any.missing = F, null.ok = TRUE)
  checkmate::assert_character(vocabularySchema, min.len = 1, max.len = 3, any.missing = F, null.ok = TRUE)
  checkmate::assert_character(cohortTables, null.ok = TRUE)
  checkmate::assert_character(achillesSchema, min.len = 1, max.len = 3, any.missing = F, null.ok = TRUE)
  checkmate::assert_choice(cdmVersion, choices = omopgenerics::supportedCdmVersions, null.ok = TRUE)

  # allow empty string to indicate no write prefix
  if (identical(writePrefix, "")) {
    writePrefix <- NULL
  }

  checkmate::assert_character(writePrefix, min.chars = 1, any.missing = FALSE, len = 1, null.ok = TRUE)

  cdmSchema <- normalizeSchema(cdmSchema, "cdmSchema")
  if (is.null(vocabularySchema)) {
    vocabularySchema <- cdmSchema
  } else {
    vocabularySchema <- normalizeSchema(vocabularySchema, "vocabularySchema")
  }
  achillesSchema <- normalizeSchema(achillesSchema, "achillesSchema")
  writeSchema <- normalizeSchema(writeSchema, "writeSchema")

  # if writePrefix argument is passed it will be override the prefix in writeSchema
  if (!is.null(writePrefix)) {
    checkmate::assert_character(writePrefix, min.chars = 1, len = 1, pattern = "^[a-z0-9_]+$")
    writeSchema["prefix"] <- writePrefix
  }

  # create source object and validate connection
  src <- dbSource(con = con, writeSchema = writeSchema)
  con <- attr(src, "dbcon")

  # Discover tables across versions before guessing the version: restricting the
  # candidates to 5.3 here would hide tables introduced in later versions.
  dbTables <- listTables(con, schema = cdmSchema)
  vocabularyDbTables <- if (identical(vocabularySchema, cdmSchema)) {
    dbTables
  } else {
    listTables(con, schema = vocabularySchema)
  }
  if (is.null(cdmVersion)) {
    versions <- omopgenerics::supportedCdmVersions
    allTables <- unique(unlist(lapply(versions, omopgenerics::omopTables)))
    allVocabularyTables <- unique(unlist(lapply(versions, function(v) tblGroup("vocab", cdmVersion = v))))
    candidates <- function(available, expected, schema) {
      selected <- expected[expected %in% tolower(available)]
      selected <- validateCdmTableCase(dbTables = available, omopTables = selected)
      purrr::map(selected, function(nm) dplyr::tbl(src = src, schema = schema, name = nm)) %>%
        rlang::set_names(tolower(selected))
    }
    discoveryTables <- c(
      candidates(dbTables, setdiff(allTables, allVocabularyTables), cdmSchema),
      candidates(vocabularyDbTables, allVocabularyTables, vocabularySchema)
    )
    cdmVersion <- omopgenerics::guessCdmVersion(discoveryTables)
    if (is.na(cdmVersion)) {
      versions <- versions[order(package_version(versions))]
      tableVersions <- lapply(versions, omopgenerics::omopTables)
      introduced <- vapply(names(discoveryTables), function(nm) {
        match(TRUE, vapply(tableVersions, function(tables) nm %in% tables, logical(1)))
      }, integer(1))
      cdmVersion <- versions[max(c(1L, introduced), na.rm = TRUE)]
    }
    checkmate::assert_choice(cdmVersion, choices = omopgenerics::supportedCdmVersions)
  }

  # Read the tables belonging to the resolved version.
  tableCdmVersion <- cdmVersion
  vocabularyTables <- tblGroup("vocab", cdmVersion = tableCdmVersion)
  expectedOmopTables <- omopgenerics::omopTables(tableCdmVersion)
  nonVocabularyTables <- setdiff(expectedOmopTables, vocabularyTables)
  cdm_tables <- expectedOmopTables
  cdm_tables <- cdm_tables[which(
    cdm_tables %in% tolower(dbTables) &
      cdm_tables %in% nonVocabularyTables
  )]
  cdm_tables <- validateCdmTableCase(dbTables = dbTables, omopTables = cdm_tables)
  tableSchemas <- rep(list(cdmSchema), length(cdm_tables)) %>%
    rlang::set_names(tolower(cdm_tables))

  if (!identical(vocabularySchema, cdmSchema)) {
    vocabulary_tables <- vocabularyTables[which(vocabularyTables %in% tolower(vocabularyDbTables))]
    vocabulary_tables <- validateCdmTableCase(
      dbTables = vocabularyDbTables,
      omopTables = vocabulary_tables
    )
    omop_tables <- c(cdm_tables, vocabulary_tables)
    tableSchemas <- c(
      tableSchemas,
      rep(list(vocabularySchema), length(vocabulary_tables)) %>%
        rlang::set_names(tolower(vocabulary_tables))
    )
  } else {
    omop_tables <- validateCdmTableCase(
      dbTables = dbTables,
      omopTables = c(
        tolower(cdm_tables),
        vocabularyTables[which(vocabularyTables %in% tolower(dbTables))]
      )
    )
    tableSchemas <- rep(list(cdmSchema), length(omop_tables)) %>%
      rlang::set_names(tolower(omop_tables))
  }

  if (length(omop_tables) == 0) {
    rlang::abort("There were no cdm tables found in the cdm_schema!")
  }
  tableSchemas <- tableSchemas[tolower(omop_tables)]

  cdmTables <- purrr::map(omop_tables, function(table_name) {
    table_schema <- tableSchemas[[tolower(table_name)]]
    dplyr::tbl(src = src, schema = table_schema, name = table_name)
  }) %>%
    rlang::set_names(tolower(omop_tables))

  if (is.null(cdmName) && ("cdm_source" %in% names(cdmTables))) {
    cdmSourceTable <- cdmTables$cdm_source %>%
    dplyr::collect() %>%
    utils::head(1)

    cdmName <- cdmSourceTable$cdm_source_abbreviation

    if (is.null(cdmName) || length(cdmName) != 1 || is.na(cdmName) || nchar(cdmName) == 0) {
      cdmName <- cdmSourceTable$cdm_source_name
    }
  }

  if (is.null(cdmName) || length(cdmName) != 1 || is.na(cdmName)) {
    cli::cli_alert_warning("cdm name not specified and could not be inferred from the cdm source table")
    cdmName <- "An OMOP CDM database"
  }

  if (!is.null(achillesSchema)) {
    achillesReqTables <- omopgenerics::achillesTables()
    acTables <- listTables(con, schema = achillesSchema)
    achilles_tables <- acTables[which(tolower(acTables) %in% achillesReqTables)]

    if (length(achilles_tables) != 3) {
      cli::cli_abort("Achilles tables not found in {achillesSchema}!")
    }

    achillesTables <- purrr::map(achilles_tables, ~dplyr::tbl(src = src, schema = achillesSchema, .)) %>%
      rlang::set_names(tolower(achilles_tables))

  } else {
    achillesTables <- list()
  }

  # Check for genomic extension tables
  genomicNames <- c("target_gene", "variant_annotation", "variant_occurrence", "genomic_test")
  genomicInDb <- genomicNames[genomicNames %in% tolower(dbTables)]
  genomicTables <- list()
  if (length(genomicInDb) > 0) {
    for (nm in genomicInDb) {
      dbNm <- dbTables[tolower(dbTables) == nm]
      genomicTables[[nm]] <- dplyr::tbl(src = src, schema = cdmSchema, name = dbNm)
    }
  }

  cdm <- omopgenerics::newCdmReference(
    tables = c(cdmTables, achillesTables),
    cdmName = cdmName,
    cdmVersion = cdmVersion,
    .softValidation = .softValidation
  )

  # Add genomic tables to cdm after creation (not part of OMOP spec validation)
  for (nm in names(genomicTables)) {
    cdm[[nm]] <- genomicTables[[nm]]
  }

  # on spark we use permanent tables prefixed with this whenever the user asks for temp tables
  attr(cdm, "temp_emulation_prefix") <- paste0(
    "temp", Sys.getpid() + stats::rpois(1, as.integer(Sys.time())) %% 1e6, "_")

  write_schema_tables <- listTables(con, schema = writeSchema)

  for (cohort_table in cohortTables) {
    nms <- paste0(cohort_table, c("", "_set", "_attrition", "_codelist"))
    x <- purrr::map(nms, function(nm) {
      if (nm %in% write_schema_tables) {
        dplyr::tbl(src = src, schema = writeSchema, name = nm)
      } else if (nm %in% toupper(write_schema_tables)) {
        dplyr::tbl(src = src, schema = writeSchema, name = toupper(nm))
      } else {
        NULL
      }
    })
    cdm[[cohort_table]] <- x[[1]]
    if(is.null(cdm[[cohort_table]])) {
      rlang::abort(glue::glue("cohort table `{cohort_table}` not found!"))
    }

    cdm[[cohort_table]] <- cdm[[cohort_table]] |>
      omopgenerics::newCohortTable(
        cohortSetRef = x[[2]],
        cohortAttritionRef = x[[3]],
        cohortCodelistRef = x[[4]],
        .softValidation = .softValidation
      )

  }

  if (dbms(con) == "snowflake") {

    s <- writeSchema %||% cdmSchema

    # Assign temp table schema
    if ("prefix" %in% names(s)) {
      s <- s[names(s) != "prefix"]
    }

    if ("catalog" %in% names(s)) {
      stopifnot("schema" %in% names(s))
      s <- c(unname(s["catalog"]), unname(s["schema"]))
    }

    if (length(s) == 2) {
      s2 <- glue::glue_sql("{DBI::dbQuoteIdentifier(con, s[1])}.{DBI::dbQuoteIdentifier(con, s[2])}", .con = con)
    } else {
      s2 <- DBI::dbQuoteIdentifier(con, s[1])
    }

    DBI::dbExecute(con, glue::glue_sql("USE SCHEMA {s2}", .con = con))
  }

  # TO BE REMOVED WHEN CIRCER WORKS WITH CDM OBJECT
  attr(cdm, "cdm_schema") <- cdmSchema
  attr(cdm, "vocabulary_schema") <- vocabularySchema
  # TO BE REMOVED WHEN DOWNSTREAM PACKAGES NO LONGER USE THESE ATTRIBUTES
  attr(cdm, "write_schema") <- writeSchema
  attr(cdm, "dbcon") <- attr(attr(cdm, "cdm_source"), "dbcon")

  return(cdm)
}

# Normalize schema arguments. Schemas can be supplied as "schema",
# "catalog.schema", c("catalog", "schema"), or named vectors. Schemas can
# also include a named `prefix`, which is applied to generated table names.
normalizeSchema <- function(schema, argName) {
  if (is.null(schema)) {
    return(NULL)
  }

  if (length(schema) == 1 && stringr::str_detect(schema, "\\.")) {
    if (stringr::str_count(schema, "\\.") != 1) {
      cli::cli_abort("`{argName}` can only have one .")
    }
    schema <- stringr::str_split(schema, "\\.")[[1]] %>%
      purrr::set_names(c("catalog", "schema"))
  }

  if (!rlang::is_named(schema)) {
    if (length(schema) == 1) {
      schema <- c("schema" = schema)
    } else if (length(schema) == 2) {
      schema <- c("catalog" = schema[1], "schema" = schema[2])
    } else {
      rlang::abort("If `{argName}` is unnamed and not NULL then it should be length 1 `c(schema)` or 2 `c(catalog, schema)`")
    }
  } else {
    allowedNames <- c("catalog", "schema", "prefix")
    checkmate::assertTRUE(all(names(schema) %in% allowedNames))

    if ("catalog" %in% names(schema)) {
      checkmate::assertTRUE("schema" %in% names(schema))
    }

    if (all(c("catalog", "schema") %in% names(schema))) {
      checkmate::assertTRUE(all(c("catalog", "schema") %in% names(schema)))
      schema <- schema[intersect(c("catalog", "schema", "prefix"), names(schema))]
    }
  }

  schema
}

validateCdmTableCase <- function(dbTables, omopTables) {
  cdm_tables_in_db <- dbTables[which(tolower(dbTables) %in% omopTables)]

  if (all(cdm_tables_in_db == toupper(cdm_tables_in_db))) {
    return(toupper(omopTables))
  }

  if (!all(cdm_tables_in_db == tolower(cdm_tables_in_db))) {
    uppercase_tables <- cdm_tables_in_db[cdm_tables_in_db == toupper(cdm_tables_in_db)]
    lowercase_tables <- cdm_tables_in_db[cdm_tables_in_db == tolower(cdm_tables_in_db)]
    mixed_tables <- cdm_tables_in_db[
      cdm_tables_in_db != toupper(cdm_tables_in_db) &
        cdm_tables_in_db != tolower(cdm_tables_in_db)
    ]

    uppercase_msg <- if (length(uppercase_tables) > 0) {
      paste(uppercase_tables, collapse = ", ")
    } else {
      "none"
    }
    lowercase_msg <- if (length(lowercase_tables) > 0) {
      paste(lowercase_tables, collapse = ", ")
    } else {
      "none"
    }
    mixed_msg <- if (length(mixed_tables) > 0) {
      paste(mixed_tables, collapse = ", ")
    } else {
      "none"
    }

    rlang::abort(c(
      "CDM database tables should be either all upppercase or all lowercase!",
      "x" = "Mixed casing detected for CDM tables.",
      "i" = paste0("Uppercase tables: ", uppercase_msg),
      "i" = paste0("Lowercase tables: ", lowercase_msg),
      "i" = paste0("Mixed-case tables: ", mixed_msg)
    ))
  }

  return(omopTables)
}

#' @importFrom dplyr tbl
#' @method tbl db_cdm
#' @export
tbl.db_cdm <- function(src, schema, name, ...) {
  con <- attr(src, "dbcon")
  fullName <- .inSchema(schema = schema, table = name, dbms = dbms(con))
  x <- dplyr::tbl(src = con, fullName) |>
    dplyr::rename_all(tolower) |>
    omopgenerics::newCdmTable(src = src, name = tolower(name))
  return(x)
}

#' Get the CDM version
#'
#' Extract the CDM version attribute from a cdm_reference object
#'
#' @param cdm A cdm object
#'
#' @return "5.3", "5.4" or "5.5"
#' @export
#'
#' @examples
#' \dontrun{
#' library(CDMConnector)
#' con <- DBI::dbConnect(duckdb::duckdb(), eunomiaDir())
#' cdm <- cdmFromCon(con, cdmSchema = "main", writeSchema = "main")
#' version(cdm)
#'
#' DBI::dbDisconnect(con, shutdown = TRUE)
#' }
version <- function(cdm) {
  lifecycle::deprecate_warn("1.3.2", "version()",
                            with = "cdmVersion()")
  checkmate::assert_class(cdm, "cdm_reference")
  versionNumber <- attr(cdm, "cdm_version")
  if (!(versionNumber %in% omopgenerics::supportedCdmVersions)) {
    rlang::abort("cdm object version attribute is not 5.3, 5.4 or 5.5.
                  Contact the maintainer.")
  }
  return(versionNumber)
}

# con = database connection
# write_schema = schema with write access
# add = checkmate collection
verify_write_access <- function(con, write_schema, add = NULL) {

  checkmate::assert_character(
    write_schema,
    min.len = 1,
    max.len = 3,
    min.chars = 1,
    any.missing = FALSE
  )

  checkmate::assert_class(add, "AssertCollection", null.ok = TRUE)
  checkmate::assert_true(.dbIsValid(con))

  tablename <- paste(c(sample(letters, 5, replace = TRUE), "_test_table"), collapse = "")
  df1 <- data.frame(chr_col = "a", numeric_col = 1, stringsAsFactors = FALSE)

  # Note: ROracle does not support integer round trip
  suppressMessages(
    .dbWriteTableSafe(con,
                      name = .inSchema(schema = write_schema, table = tablename, dbms = dbms(con)),
                      value = df1,
                      overwrite = TRUE)
  )

  withr::with_options(list(databaseConnectorIntegerAsNumeric = FALSE), {
    df2 <- dplyr::tbl(con, .inSchema(write_schema, tablename, dbms = dbms(con))) %>%
      dplyr::collect() %>%
      as.data.frame() %>%
      dplyr::rename_all(tolower) %>% # dbWriteTable can create uppercase column names on snowflake
      dplyr::select("chr_col", "numeric_col") # bigquery can reorder columns
  })

  DBI::dbRemoveTable(con, .inSchema(write_schema, tablename, dbms = dbms(con)))

  if (tablename %in% listTables(con, write_schema)) {
    cli::cli_inform("Write access verified but temp table `{name}` was not properly dropped!")
  }

  if (!isTRUE(all.equal(df1, df2))) {
    msg <- paste("Write access to schema", write_schema, "could not be verified.")

    if (is.null(add)) {
      rlang::abort(msg)
    } else {
      add$push(msg)
    }
  }
  invisible(NULL)
}

#' CDM table selection helper
#'
#' The OMOP CDM tables are grouped together and the `tblGroup` function allows
#' users to easily create a CDM reference including one or more table groups.
#'
#' The "default" table group is meant to capture the most commonly used set
#' of CDM tables. Currently the "default" group is: person,
#' observation_period, visit_occurrence,
#' visit_detail, condition_occurrence, drug_exposure, procedure_occurrence,
#' device_exposure, measurement, observation, death, note, note_nlp, specimen,
#' fact_relationship, location, care_site, provider, payer_plan_period,
#' cost, drug_era, dose_era, condition_era, concept, vocabulary,
#' concept_relationship, concept_ancestor, concept_synonym, drug_strength
#'
#'
#' @param group A character vector of CDM table groups: "vocab", "clinical",
#' "all", "default", "derived".
#' @param cdmVersion The OMOP CDM version whose table groups should be returned.
#' Defaults to "5.3" for backwards compatibility.
#'
#' @return A character vector of CDM tables names in the groups
#' @export
#'
#' @examples
#' \dontrun{
#' con <- DBI::dbConnect(RPostgres::Postgres(),
#'                       dbname = "cdm",
#'                       host = "localhost",
#'                       user = "postgres",
#'                       password = Sys.getenv("PASSWORD"))
#'
#' cdm <- cdmFromCon(con, cdmName = "test", cdmSchema = "public") %>%
#'   cdmSelectTbl(tblGroup("vocab"))
#' }
tblGroup <- function(group, cdmVersion = "5.3") {
  # groups are defined in the internal package dataframe called spec_cdm_table
  # created by a script in the extras folder
  checkmate::assert_subset(group, c("vocab", "clinical", "all", "default", "derived"))
  checkmate::assert_choice(cdmVersion, choices = names(spec_cdm_table))
  spec <- spec_cdm_table[[cdmVersion]]
  purrr::map(group, ~ spec[spec[[paste0("group_", .)]], ]$cdmTableName) %>%
    unlist() %>%
    unique()
}

#' Get the database management system (dbms) from a cdm_reference or DBI
#' connection
#'
#' @param con A DBI connection or cdm_reference
#'
#' @return A character string representing the dbms that can be used with
#'   SqlRender
#' @export
#'
#' @examples
#' \dontrun{
#' con <- DBI::dbConnect(duckdb::duckdb(), dbdir = eunomiaDir())
#' cdm <- cdmFromCon(con)
#' dbms(cdm)
#' dbms(con)
#' }
dbms <- function(con) {

  if (methods::is(con, "cdm_reference")) {
    con <- attr(con, "dbcon")
  } else if (methods::is(con, "Pool")) {
    if (!rlang::is_installed("pool")) {
      rlang::abort("Please install the pool package.")
    }
    con <- pool::localCheckout(con)
  }

  if (is.null(con)) {
    return("local")
  }

  checkmate::assertClass(con, "DBIConnection")

  if (!is.null(attr(con, "dbms"))) {
    return(attr(con, "dbms"))
  }

result <- if (inherits(con, "Microsoft SQL Server")) {
  "sql server"
} else if (inherits(con, "RedshiftConnection")) {
  "redshift"
} else if (inherits(con, "PqConnection") || inherits(con, "PostgreSQL")) {
  "postgresql"
} else if (inherits(con, "BigQueryConnection")) {
  "bigquery"
} else if (inherits(con, "SQLiteConnection")) {
  "sqlite"
} else if (inherits(con, "duckdb_connection")) {
  "duckdb"
} else if (inherits(con, "Spark SQL")) {
  "spark"
} else if (inherits(con, "spark_connection")) {
  "spark"
} else if (inherits(con, "OraConnection")) {
  "oracle"
} else if (inherits(con, "Oracle")) {
  "oracle"
} else if (inherits(con, "Snowflake")) {
  "snowflake"
} else {
  cli::cli_abort("Unsupported connection class. Connection has class {class(con)}")
  supported_con <- c(
    "Microsoft SQL Server",
    "PqConnection",
    "PostgreSQL",
    "RedshiftConnection",
    "BigQueryConnection",
    "SQLiteConnection",
    "duckdb_connection",
    "Spark SQL",
    "spark_connection",
    "OraConnection",
    "Oracle",
    "Snowflake"
  )
  cli::cli_abort(c(
    "Unsupported connection class",
    "i" = "Connection has class {class(con)}",
    "i" = "Only {supported_con} are supported"
  ))
}

  return(result)
}

#' Extract CDM metadata
#'
#' Extract the name, version, and selected record counts from a cdm.
#'
#' @param cdm A cdm object
#' @param computeDataHash Compute a hash of the CDM. See ?DatabaseConnector::computeDataHash for details.
#'
#' @return A named list of attributes about the cdm including selected fields
#' from the cdm_source table and record counts from the person and
#' observation_period tables
#' @export
#'
#' @examples
#' \dontrun{
#' library(CDMConnector)
#' con <- DBI::dbConnect(duckdb::duckdb(), eunomiaDir())
#' cdm <- cdmFromCon(con, "main")
#' snapshot(cdm)
#'
#' DBI::dbDisconnect(con, shutdown = TRUE)
#' }
snapshot <- function(cdm, computeDataHash = FALSE) {
  checkmate::assertTRUE("cdm_source" %in% names(cdm))
  checkmate::assertTRUE("vocabulary" %in% names(cdm))
  checkmate::assertTRUE("person" %in% names(cdm))
  checkmate::assertTRUE("observation_period" %in% names(cdm))
  checkmate::assertLogical(computeDataHash, len = 1, any.missing = FALSE)

  if (isTRUE(computeDataHash)) {

    if (!isInstalled("DatabaseConnector", "7")) {
      cli::cli_abort(c("DatabaseConnector version 7 or later is required to use computeDataHash.",
      i = "Please install the latest version of DatabaseConnector."))
    }

    if (!methods::is(cdmSource(cdm), "db_cdm")) {
      cli::cli_abort("Only database backed CDMs are supported by computeDataHash.")
    }

    cli::cli_inform("Computing a hash of the CDM schema")
    dataHash <- DatabaseConnector::computeDataHash(cdmCon(cdm), paste(attr(cdm, "cdm_schema"), collapse = "."))
  } else {
    dataHash <- ""
  }

  person_count <- cdm$person %>%
    dplyr::ungroup() %>%
    dplyr::summarise(n = dplyr::n()) %>%
    dplyr::pull(.data$n)
  stopifnot(length(person_count) == 1L)

  observation_period_count <- cdm$observation_period %>%
    dplyr::ungroup() %>%
    dplyr::summarise(n = dplyr::n()) %>%
    dplyr::pull(.data$n)
  stopifnot(length(observation_period_count) == 1L)

  observation_period_range <- cdm$observation_period %>%
    dplyr::ungroup() %>%
    dplyr::summarise(
      max = max(.data$observation_period_end_date, na.rm = TRUE),
      min = min(.data$observation_period_start_date, na.rm = TRUE)
    ) %>%
    dplyr::collect()
  stopifnot(nrow(observation_period_range) == 1L)

  snapshot_date <- as.character(format(Sys.Date(), "%Y-%m-%d"))

  vocab_version <-
    cdm$vocabulary %>%
    dplyr::filter(.data$vocabulary_id == "None") %>%
    dplyr::pull(.data$vocabulary_version)

  if (length(vocab_version) == 0L) {
    vocab_version <- NA_character_
  } else if (length(vocab_version) > 1L) {
    rlang::warn(paste("More than one vocab_version in the vocabulary table!", paste(vocab_version, collapse = ", ")))
    vocab_version <- vocab_version[1]
  }

  cdm_source <- dplyr::collect(cdm$cdm_source)
  if (nrow(cdm_source) == 0) {
    cdm_source <- dplyr::tibble(
      vocabulary_version = vocab_version,
      cdm_source_name = "",
      cdm_holder = "",
      cdm_release_date = "",
      cdm_version = attr(cdm, "cdm_version"),
      source_description = "",
      source_documentation_reference = ""
    )
  }

  cdm_source %>%
    dplyr::mutate(
      cdm_name = dplyr::coalesce(attr(cdm, "cdm_name"), as.character(NA)),
      vocabulary_version = dplyr::coalesce(
        .env$vocab_version, .data$vocabulary_version
      ),
      person_count = .env$person_count,
      observation_period_count = .env$observation_period_count,
      earliest_observation_period_start_date =
        .env$observation_period_range$min,
      latest_observation_period_end_date = .env$observation_period_range$max,
      snapshot_date = .env$snapshot_date,
      cdm_data_hash = .env$dataHash
    ) %>%
    dplyr::select(
      "cdm_name",
      "cdm_source_name",
      "cdm_description" = "source_description",
      "cdm_documentation_reference" = "source_documentation_reference",
      "cdm_version",
      "cdm_holder",
      "cdm_release_date",
      "vocabulary_version",
      "person_count",
      "observation_period_count",
      "earliest_observation_period_start_date",
      "latest_observation_period_end_date",
      "snapshot_date",
      "cdm_data_hash"
    ) %>%
    dplyr::mutate_all(as.character)
}

#' Get cdm write schema
#'
#' @param cdm A cdm reference object created by `cdmFromCon`
#'
#' @return The database write schema
#' @export
#'
#' @examples
#' \dontrun{
#' con <- DBI::dbConnect(duckdb::duckdb(), dbdir = eunomiaDir())
#'
#' cdm <- cdmFromCon(con = con, cdmName = "Eunomia",
#'                   cdmSchema =  "main", writeSchema = "main")
#'
#' cdmWriteSchema(cdm)
#'
#' DBI::dbDisconnect(con)
#' }
cdmWriteSchema <- function(cdm) {
  attr(attr(cdm, "cdm_source"), "write_schema")
}

#' Get underlying database connection
#'
#' @param cdm A cdm reference object created by `cdmFromCon`
#'
#' @return A reference to the database containing tables in the cdm reference
#' @export
#'
#' @examples
#' \dontrun{
#' con <- DBI::dbConnect(duckdb::duckdb(), dbdir = eunomiaDir())
#'
#' cdm <- cdmFromCon(con = con, cdmName = "Eunomia",
#'                   cdmSchema =  "main", writeSchema = "main")
#'
#' cdmCon(cdm)
#'
#' DBI::dbDisconnect(con)
#' }
cdmCon <- function(cdm) {
  attr(attr(cdm, "cdm_source"), "dbcon")
}
