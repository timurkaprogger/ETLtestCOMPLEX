import pytest
import sys
import os

# Хитрость: добавляем папку dags в пути Python, чтобы тесты могли импортировать наш код
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../dags')))

from unittest.mock import MagicMock

# Заглушаем Airflow, чтобы не устанавливать его локально для запуска простых тестов
sys.modules['airflow'] = MagicMock()
sys.modules['airflow.operators'] = MagicMock()
sys.modules['airflow.operators.python'] = MagicMock()
sys.modules['airflow.operators.bash'] = MagicMock()

from rick_and_morty_oop import DataValidator

def test_data_validator_valid_record():
    """Тест проверяет, что идеальная запись из API проходит валидацию успешно."""
    validator = DataValidator()
    
    # Имитируем идеальный ответ от API (Mock data)
    raw_data = [{
        "id": 1,
        "name": "Rick Sanchez",
        "status": "Alive",
        "species": "Human",
        "gender": "Male",
        "origin": {"name": "Earth (C-137)", "url": ""},
        "location": {"name": "Citadel of Ricks", "url": ""},
        "episode": ["https://rickandmortyapi.com/api/episode/1"]
    }]
    
    df = validator.validate_and_format(raw_data)
    
    # Проверки (Assertions)
    assert len(df) == 1, "Запись не должна была быть отброшена"
    assert df.iloc[0]['name'] == "Rick Sanchez", "Имя персонажа искажено"
    assert "Earth" in df.iloc[0]['origin'], "Поле origin распарсилось неверно"

def test_data_validator_invalid_record():
    """Тест проверяет, что Pydantic отбрасывает записи без обязательных полей."""
    validator = DataValidator()
    
    # Имитируем сломанный ответ (нет поля id, которое обязательно по схеме)
    raw_data = [{
        "name": "Morty Smith",
        "status": "Alive",
        "species": "Human",
        "gender": "Male",
        "origin": {"name": "Earth", "url": ""},
        "location": {"name": "Earth", "url": ""},
        "episode": []
    }]
    
    df = validator.validate_and_format(raw_data)
    
    # Проверяем, что битая запись не попала в финальный DataFrame
    assert len(df) == 0, "Pydantic пропустил битую запись без ID!"
