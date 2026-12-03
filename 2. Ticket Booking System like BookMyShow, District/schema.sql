create table events (
    id bigserial primary key,
    title text not null,
    venue text not null,
    city text not null,
    starts_at timestamptz not null
);

create table seats (
    event_id bigint not null references events,
    seat_id text not null,
    price int not null, -- in paise
    primary key (event_id, seat_id)
);

create table bookings (
    id text primary key,
    user_id bigint not null,
    event_id bigint not null references events,
    seat_ids text[] not null,
    status text not null default 'held', -- held / confirmed / expired
    payment_id text,
    expires_at timestamptz not null,
    created_at timestamptz not null default now()
);

-- the final guard: one row per seat, so a seat can never be booked twice
create table booked_seats (
    event_id bigint not null,
    seat_id text not null,
    booking_id text not null references bookings,
    primary key (event_id, seat_id),
    foreign key (event_id, seat_id) references seats
);

-- seed
insert into events (title, venue, city, starts_at) values
    ('Rock Night', 'Stadium One', 'Bangalore', now() + interval '30 days'),
    ('Movie Premiere', 'Screen 4', 'Chennai', now() + interval '7 days');

insert into seats (event_id, seat_id, price)
select e.id, r || n, case when r = 'A' then 200000 else 100000 end
from events e, unnest(array['A', 'B', 'C']) r, generate_series(1, 10) n;
