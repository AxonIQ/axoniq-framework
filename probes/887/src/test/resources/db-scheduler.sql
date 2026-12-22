create table if not exists scheduled_tasks (
  task_name varchar(100) not null, task_instance varchar(100) not null, task_data blob,
  execution_time timestamp with time zone not null, picked boolean not null, picked_by varchar(50),
  last_success timestamp with time zone, last_failure timestamp with time zone, consecutive_failures int,
  last_heartbeat timestamp with time zone, version bigint not null, priority smallint, state varchar(50),
  primary key (task_name, task_instance)
);
