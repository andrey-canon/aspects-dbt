-- A datetime as the course enrollment sink writes it: in UTC, with the given
-- format, and without the fraction when the microseconds are zero.
{% macro platform_sink_datetime(value, format) -%}
    replaceOne(formatDateTime({{ value }}, '{{ format }}', 'UTC'), '.000000', '')
{%- endmacro %}

-- The columns of a course enrollment sink row, built from the platform
-- replication copies: same names, types and text formats as the rows the
-- course enrollment sink writes to event_sink.course_enrollment. Reads the
-- "enrollment" alias; the username expression is given by the caller.
{% macro platform_course_enrollment_columns(username) -%}
    enrollment.id as id,
    enrollment.course_id as course_key,
    ifNull(
        {{ platform_sink_datetime("enrollment.created", "%Y-%m-%dT%H:%i:%S.%fZ") }}, ''
    ) as created,
    enrollment.is_active as is_active,
    toLowCardinality(enrollment.mode) as mode,
    {{ username }} as username,
    enrollment.user_id as user_id,
    generateUUIDv4() as dump_id,
    {{ platform_sink_datetime("now64(6, 'UTC')", "%Y-%m-%d %H:%i:%S.%f+00:00") }}
    as time_last_dumped
{%- endmacro %}

-- Sink rows for the given enrollments, with the username from the latest
-- version of each user in the auth_user copy (empty if it has not arrived),
-- optionally limited by an extra condition.
-- is_deleted is checked even after final: in the views, "enrollments" is the
-- inserted block, read without final.
{% macro platform_course_enrollment_rows(enrollments, condition="1 = 1") -%}
    select {{ platform_course_enrollment_columns("ifNull(learner.username, '')") }}
    from {{ enrollments }} as enrollment
    left join
        (
            select id, username
            from {{ source("platform", "auth_user") }} final
            where is_deleted = 0
        ) as learner
        on learner.id = enrollment.user_id
    where enrollment.is_deleted = 0 and ({{ condition }})
{%- endmacro %}

-- Post hook of course_enrollment: the views only see rows inserted after they
-- exist, so add one row for each enrollment already in the copy that has no row
-- yet. Safe to repeat on every run.
{% macro platform_course_enrollment_backfill(target) -%}
    insert into {{ target }}
    {{
        platform_course_enrollment_rows(
            "(select * from "
            ~ source("platform", "student_courseenrollment")
            ~ " final)",
            "enrollment.id not in (select id from " ~ target ~ ")",
        )
    }}
{%- endmacro %}
