import logging
import random
from faker import Faker


def extract_users(num_users=1000):
    logging.info(f'Generating {num_users} fake users via Faker...')

    fake = Faker()
    users_data = []

    for i in range(1, num_users + 1):
        if i % 10 == 0:
            country_value = None
        else:
            country_value = fake.country()

        user = {
            'id': i,
            'name': fake.name(),
            'username': fake.user_name(),
            'email': fake.email(),
            'country': country_value,
            'is_active': random.choice([True, False])
        }

        users_data.append(user)

    users_data.append({'id': 10, 'name': 'Duplicate One', 'username': 'dup1', 'email': 'dup1@test.com', 'country': 'USA', 'is_active': True})
    users_data.append({'id': 50, 'name': 'Duplicate Two', 'username': 'dup2', 'email': 'dup2@test.com', 'country': 'Canada', 'is_active': False})

    logging.info(f'Successfully generated {len(users_data)} users.')

    return users_data