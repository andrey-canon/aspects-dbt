{#
    The rows the course enrollment sink sends today, rebuilt from the platform
    replication copies, with the structure of event_sink.course_enrollment.
    Two materialized views write to this table:
    - course_enrollment_mv fires on inserts into the enrollment copy (a new or
      changed enrollment) and takes the username from the auth_user copy;
    - course_enrollment_user_mv fires on inserts into the auth_user copy (a new
      or renamed user; the connector sends no row when only other columns, such
      as last_login, change) and writes the latest version of each of that
      user's enrollments with the new username. It also fills the username of
      enrollments whose row arrived before their user's, as in a snapshot.
    catchup is off because it would insert the views' union over every version
    of every row in the copies; the post hook adds one row for each enrollment
    already in the copy instead.
    Every row the connector writes produces rows here, as every send of the
    sink does: a new snapshot (e.g. after the connector's binary log position
    was purged) adds rows for every enrollment again.
#}
{{
    config(
        materialized="materialized_view",
        schema=env_var("ASPECTS_PLATFORM_DATABASE", "platform"),
        engine=get_engine("MergeTree()"),
        primary_key="(course_key, user_id, time_last_dumped)",
        order_by="(course_key, user_id, time_last_dumped)",
        contract={"enforced": true},
        catchup=False,
        post_hook="{{ platform_course_enrollment_backfill(this) }}",
    )
}}

-- mv:begin
{{ platform_course_enrollment_rows(source("platform", "student_courseenrollment")) }}
-- mv:end
union all
-- user_mv:begin
select {{ platform_course_enrollment_columns("learner.username") }}
from {{ source("platform", "auth_user") }} as learner
inner join
    (
        select *
        from {{ source("platform", "student_courseenrollment") }} final
        where is_deleted = 0
    ) as enrollment
    on enrollment.user_id = learner.id
where
    learner.is_deleted = 0
    -- user_mv:end
    
