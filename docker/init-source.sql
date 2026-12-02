CREATE TABLE IF NOT EXISTS public.source_records (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

INSERT INTO public.source_records (id, name, email, updated_at)
VALUES
    (1, 'Ada Lovelace', 'ada@example.com', NOW() - INTERVAL '2 days'),
    (2, 'Grace Hopper', 'grace@example.com', NOW() - INTERVAL '1 day'),
    (3, 'Katherine Johnson', 'katherine@example.com', NOW())
ON CONFLICT (id) DO NOTHING;
