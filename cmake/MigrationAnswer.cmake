# Whether a build that does not know a migration may go on with a database that has it. Every migration file says so in
# one line of its own, and the configure stops without it:
#   -- older builds: yes, <why>      an older build works on this schema as before
#   -- older builds: no, <why>       it answers 503 until it is updated (the answer when in doubt)
# The answer is recorded with the migration (gateway_schema_migrations.older_builds).
function(gw_migration_answer out file)
    file(STRINGS "${file}" _lines REGEX "older builds:")
    list(LENGTH _lines _count)
    if(NOT _count EQUAL 1 OR NOT _lines MATCHES "^-- older builds: (yes|no), [^ ]")
        message(FATAL_ERROR "${file}: a migration says once, in a line of its own, whether an older build may go on "
            "with it: '-- older builds: yes, <why>' or '-- older builds: no, <why>'")
    endif()
    set(${out} "${CMAKE_MATCH_1}" PARENT_SCOPE)
endfunction()
