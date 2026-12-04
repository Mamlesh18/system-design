-- event details live in cassandra, postgres only keeps what booking needs (transactions)

create table seats (
    event_id text not null,
    seat_id text not null,
    price int not null, -- in paise
    primary key (event_id, seat_id)
);

create table bookings (
    id text primary key,
    user_id bigint not null,
    event_id text not null,
    seat_ids text[] not null,
    status text not null default 'held', -- held / confirmed / expired
    payment_id text,
    expires_at timestamptz not null,
    created_at timestamptz not null default now()
);

-- the final guard: one row per seat, so a seat can never be booked twice
create table booked_seats (
    event_id text not null,
    seat_id text not null,
    booking_id text not null references bookings,
    primary key (event_id, seat_id),
    foreign key (event_id, seat_id) references seats
);
