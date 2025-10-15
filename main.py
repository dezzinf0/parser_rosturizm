import re
import json
import httpx
import random
import asyncio
import requests
import pandas as pd
from tqdm import tqdm
from typing import Any
from pathlib import Path
from datetime import datetime
from functools import partial
from colorama import Fore, init


REQUEST_WAIT_TIME = (2, 10)  # мин. и макс. время паузы между запросами (сек.)
BASE_URL = 'https://tourism.fsa.gov.ru/api/v1'
ROWS_LIMIT = 0  # 0 - нет ограничения
BATCH_SIZE = 100  # количество одновременных запросов на сервер
JSON_DATA_FILE = 'data.json'  # файл с предзагруженными списками отелей без доп. инфы
LOAD_FROM_FILE = False  # True - прочитать из data.json, False - запрос серверу
XLSX_FILES_DIR_PATH = 'results'  # путь до папки для XLSX файлов

REQUEST_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
    "Accept-Language": "ru-RU,ru;q=0.8,en-US;q=0.5,en;q=0.3",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}

# Настройки прокси
proxies_credentials = [
    {
        'url': "185.234.59.17:15873",
        'user': "Muf4vA",
        'pass': "DAvTYhUt6UKz",
    }
]


# URL для смены IP
IP_CHANGE_URL = "https://changeip.mobileproxy.space/?proxy_key=6c6673d0d591228383eded15f52d9ea7"

init(autoreset=True)


def error(msg: Any) -> str:
    '''Добавляет красный крестик в начало строки'''
    return f'{Fore.RED}✘{Fore.RESET} {msg}'


def success(msg: Any) -> str:
    '''Добавляет зеленую галочку в начало строки'''
    return f'{Fore.GREEN}✔{Fore.RESET} {msg}'


def attention(msg: Any) -> str:
    '''Добавляет желтые восклицательные знаки в начало строки'''
    return f'{Fore.YELLOW}!!{Fore.RESET} {msg}'


def __get_xlsx_path(
    filename_no_ext: str = 'data',
    directory_path: str | None = None,
    completed: int = 0,
    total: int = 0
) -> str:
    '''
    Путь до XLSX файла

    Args:
        filename_no_ext (str): Имя XLSX файла без расширения. По-умолчанию: data
        directory_path (str|None): Путь до каталога с XLSX файлом. По-умолчанию: None.
        completed (int, optional): Количество завершенных запросов. По-умолчанию: 0.
        total (int, optional): Общее количество запросов. По-умолчанию: 0.

    Raises:
        ValueError: Значение completed должно быть >= 0
        ValueError: Значение total должно быть >= 0

    Returns:
        str: Путь до файла XLSX
    '''
    output_dir_path = Path(XLSX_FILES_DIR_PATH)
    filename = Path(f'{filename_no_ext}.xlsx')

    if not completed >= 0:
        raise ValueError('Значение completed должно быть >= 0')
    if not total >= 0:
        raise ValueError('Значение total должно быть >= 0')
    if directory_path:
        output_dir_path = output_dir_path / Path(directory_path)
        try:
            output_dir_path.mkdir(parents=True, exist_ok=True)
        except Exception as e:
            print(error(e))
            exit()
    if completed >= 0 and total > 0:
        filename = Path(f'({completed} из {total}) {filename_no_ext}.xlsx')
    result = str(output_dir_path / filename)
    return result


def __get_proxy():
    prxy_creds = random.choice(proxies_credentials)
    return {
        "http": f"http://{prxy_creds['user']}:{prxy_creds['pass']}@{prxy_creds['url']}",
        "https": f"http://{prxy_creds['user']}:{prxy_creds['pass']}@{prxy_creds['url']}"
    }


async def change_ip():
    """Меняет IP через мобильный прокси"""
    try:
        limits = httpx.Limits(max_connections=2,
                              max_keepalive_connections=10)
        timeout = httpx.Timeout(10.0)
        async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
            await client.get(IP_CHANGE_URL, timeout=10)
        print(success('IP успешно изменён'))
        await asyncio.sleep(5)
        return True
    except Exception as e:
        print(error(f'Ошибка при смене IP: {e}'))
        return False


def __clean_string(s: str) -> str:
    '''
    Заменяет любые whitespace-символы (включая \n, \t, \r, неразрывный пробел и др.) на один пробел

    Args:
        s (str): Исходная строка

    Returns:
        str: "очищенная" строка
    '''
    return re.sub(r'\s+', ' ', s).strip()


def __connection_error(response: requests.Response) -> ConnectionError:
    '''
    Составляет ConnectionError для Response

    Args:
        response (requests.Response): Response

    Returns:
        ConnectionError: `[status_code reason] response_text`
    '''
    msg = json.loads(response.text)['message']
    return ConnectionError(
        f'[{response.status_code} {response.reason}] {msg}'
    )


async def __send_request(
    url: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, Any] | None = None,
    use_proxy: bool = False
) -> httpx.Response:
    '''
    Отправка GET-запроса

    Args:
        url (str): URL
        params (dict[str, Any] | None, optional): Параметры запроса. По-умолчанию: None.
        headers (dict[str, Any] | None, optional): Заголовки запроса. По-умолчанию: None.
        use_proxy (bool, optional): Использовать прокси. По-умолчанию: False.

    Returns:
        httpx.Response: Json
    '''
    proxy = None
    if use_proxy:
        proxy = __get_proxy().get('https')
        await change_ip()

    limits = httpx.Limits(max_connections=2,
                          max_keepalive_connections=10)
    timeout = httpx.Timeout(10.0)

    async with httpx.AsyncClient(
        limits=limits,
        timeout=timeout,
        proxy=proxy,
        params=params,
        headers=headers
    ) as client:
        response = await client.get(url)
        while response.status_code != 200:
            sleep_time = random.randint(*REQUEST_WAIT_TIME)
            await asyncio.sleep(sleep_time)
            if 400 <= response.status_code < 500 and not use_proxy:
                return await __send_request(url, params, headers, use_proxy=True)
            response = await client.get(url)
        return response


async def __get_hotels_amount() -> int:
    '''Количество отелей в списке'''
    params = {
        # 'page': 1,
        'limit': 1,
    }
    response = await __send_request(
        f'{BASE_URL}/resorts/hotels/showcase',
        params=params,
        headers=REQUEST_HEADERS
    )
    json_hotels = response.json()
    return int(json_hotels['total'])


def __chunked(lst: list, chunk_size: int) -> list[list]:
    '''
    Разбиение списка на подсписки одинаковых размеров

    Args:
        lst (list): Исходный список
        chunk_size (int): Размер подсписков

    Raises:
        ValueError: chunk_size должен быть больше 0

    Returns:
        list[list]: Разбитый на подсписки список
    '''
    if chunk_size > 0:
        return [lst[i: i + chunk_size] for i in range(0, len(lst), chunk_size)]
    raise ValueError('chunk_size должен быть больше 0')


async def __parse_additional_data(
    hotels_ids: list[str],
    batch_size: int = BATCH_SIZE,
    use_proxy: bool = False
) -> dict[str, dict[str, str]]:
    '''
    Загружает доп. информацию пачками по batch_size запросов

    Args:
        hotels_ids (list[str]): id отелей
        batch_size (int, optional): Количество одновременных запросов. По-умолчанию: BATCH_SIZE
        use_proxy (bool): Использовать прокси. По-умолчанию: False

    Returns:
        dict[str,dict[str,str]]: response['data'] с заполненными телефонами и email
    '''

    async def fetch_one(
        client: httpx.AsyncClient,
        hotel_id: str
    ) -> tuple[str, dict[str, str]] | tuple[str, Exception]:
        url = f"{BASE_URL}/resorts/common/{hotel_id}/additional-info"
        try:
            response = await client.get(url)
            response.raise_for_status()
            return hotel_id, dict(response.json())
        except Exception as e:
            return hotel_id, e

    results = {}
    batches = __chunked(hotels_ids, batch_size)

    limits = httpx.Limits(max_connections=batch_size,
                          max_keepalive_connections=min(10, batch_size))
    timeout = httpx.Timeout(10.0)

    proxy = __get_proxy().get('https') if use_proxy else None

    async with httpx.AsyncClient(limits=limits, timeout=timeout, proxy=proxy, headers=REQUEST_HEADERS) as client:
        for batch in batches:
            tasks = [fetch_one(client, hid) for hid in batch]
            batch_results = await asyncio.gather(*tasks)
            results.update(batch_results)

    return results


async def __insert_additional_data(
    hotels_ids: list[str],
    hotels_dict: dict[str, Any],
    pbar_desc: str = 'Парсинг номеров и email',
    dump_temp: bool = True,
    dump_temp_path: str | None = None,
    batch_size: int = BATCH_SIZE
) -> list[str]:
    '''
    Добавляет дополнительную информацию (номера телефонов и email)

    Args:
        hotels_ids (list[str]): id отелей
        hotels_dict (dict[str, Any]): Словарь отелей
        pbar_desc (str): Описание прогрессбара. По умолчанию `Парсинг номеров и email`
        dump_temp (bool): Дампать промежуточные результаты в файл. По-умолчанию: `True`
        dump_temp_path (str): Дампать промежуточные результаты в файл. Должен быть указан, если `dump_temp=True`. По-умолчанию: `True`
        batch_size (int, optional): Количество одновременных запросов. По-умолчанию: `BATCH_SIZE`

    Raises:
        ValueError: dump_temp_path должен быть указан, если dump_temp=True

    Returns:
        list[str]: Список пропущенных id отелей
    '''
    if dump_temp_path is None and dump_temp is True:
        raise ValueError(
            'dump_temp_path должен быть указан, если dump_temp=True'
        )

    skipped = []
    tqdm_kwargs = {
        'desc': pbar_desc,
        'unit': 'hotel',
        'total': len(hotels_ids),
        'leave': True,
    }
    chunked_ids = __chunked(hotels_ids, batch_size)
    use_proxy = False
    with tqdm(**tqdm_kwargs) as pbar:
        for id_chunk in chunked_ids:
            pbar_messages = []
            additional_data = await __parse_additional_data(id_chunk, batch_size)

            for hotel_id, data in additional_data.items():
                error_msg = ''
                if isinstance(data, Exception):
                    if isinstance(data, httpx.HTTPError):
                        error_msg = error(
                            f'{__clean_string(str(data.__doc__))} {data.request.url}')
                        if isinstance(data, httpx.ConnectTimeout):
                            use_proxy = not use_proxy
                            await change_ip()
                    else:
                        error_msg = error(
                            f'{__clean_string(str(data.__doc__))} {data}')
                    error_msg = __clean_string(error_msg)
                    if error_msg != '':
                        pbar_messages.append(error_msg)
                    skipped.append(hotel_id)
                    pbar.desc = f'{pbar_desc}(в ожидании {len(skipped)})'
                else:
                    hotels_dict[hotel_id]['phone'] = data['phone']
                    hotels_dict[hotel_id]['email'] = data['email']
                    hotels_dict[hotel_id]['ownerPhone'] = data['ownerPhone']
                    hotels_dict[hotel_id]['ownerEmail'] = data['ownerEmail']
                pbar.update(1)
            pbar_message = '\n'.join(pbar_messages)
            if pbar_message != '':
                pbar.write(pbar_message)

            if dump_temp:
                filepath = __get_xlsx_path(
                    directory_path=dump_temp_path,
                    completed=pbar.n,
                    total=len(hotels_ids)
                )
                pbar.write(f'Сохранение в файл {filepath}')
                try:
                    await dump_json(list(hotels_dict.values()), filepath)
                except Exception as e:
                    pbar.write(
                        error(f'Не удалось сохранить в XLSX: {e}'))
                else:
                    pbar.write(
                        success(f'Сохранено в файл {filepath}'))

            await asyncio.sleep(random.randint(*REQUEST_WAIT_TIME))

    return skipped


async def get_hotels(
    limit: int = 0,
    load_additional_info: bool = False,
    load_from_file: bool = False,
    dump_temp: bool = True,
    dump_results: bool = True,
    dump_results_path: str | None = None
) -> dict[str, dict]:
    '''
    Запрос списка отелей

    Args:
        limit (int, optional): Лимит количества отелей в списке. Без лимита: `0`
        load_additional_info (bool, optional): Загрузка дополнительной информации об отеле. По-умолчанию: `False`
        load_from_file (bool, optional): Загрузка основных данных из файла. По-умолчанию: `False`
        dump_temp (bool, optional): Дампать промежуточные результаты в файл. По-умолчанию: `True`
        dump_results (bool, optional): Дампать финальные результаты в файл. По-умолчанию: `True`
        dump_results_path (str, optional): Директория для результатов. \
            Должен быть указан, если `dump_results=True`. По-умолчанию: `None`

    Raises:
        ValueError: limit не может быть < 0
        ValueError: dump_results_path должен быть указан, если dump_results=True
        ConnectionError: `[response_status_code response_reason] msg`

    Returns:
        dict[str,dict]: `{'id': 'информация_об_отеле'}`
    '''

    if dump_results_path is None and dump_results is True:
        raise ValueError(
            'dump_results_path должен быть указан, если dump_results=True'
        )

    if load_from_file and Path(JSON_DATA_FILE).exists():
        print(success(f'Чтение из файла {JSON_DATA_FILE}'))
        with open(JSON_DATA_FILE, 'r', encoding='utf8') as f:
            json_hotels = json.loads(f.read())
    else:
        params = {
            # 'page': 1,
            'limit': limit,
        }
        if limit < 0:
            raise ValueError('limit не может быть < 0')
        elif limit == 0:
            params['limit'] = await __get_hotels_amount()

        response = await __send_request(
            f'{BASE_URL}/resorts/hotels/showcase',
            params=params,
            headers=REQUEST_HEADERS
        )

        json_hotels = response.json()

    if not json_hotels or not json_hotels.get('data'):
        return json_hotels or {}

    hotels_dict = {h['id']: h for h in json_hotels['data']}
    if load_additional_info:
        hotels_ids = list(hotels_dict.keys())
        skipped_ids = [1]
        while len(skipped_ids) > 0:
            skipped_ids = await __insert_additional_data(
                hotels_ids,
                hotels_dict,
                dump_temp=dump_temp,
                dump_temp_path=dump_results_path
            )
    if dump_results:
        filepath = __get_xlsx_path(directory_path=dump_results_path)
        await dump_json(list(hotels_dict.values()), filepath)
        await dump_json(list(hotels_dict.values()), __get_xlsx_path())
    return hotels_dict


async def _json_to_dataframe(
    json_data: list[dict[str, Any]],
    show_pbar: bool = True
) -> pd.DataFrame:
    '''
    Преобразование данных из response['data'] в Pandas-таблицу

    Args:
        json_data (dict): response['data']
        show_pbar (bool): Отображать прогрессбар. Поумолчанию: True

    Returns:
        pd.DataFrame: Pandas-таблица
    '''
    async def unpack_dict(dct: dict) -> str:
        return dct.get('name') or ''

    async def unpack_list(lst: list[dict]) -> str:
        result = []
        for i in lst:
            if isinstance(i, dict):
                if 'services' in v:
                    _item = await unpack_list(i['services'])
                else:
                    _item = await unpack_dict(i)
            else:
                if i == 'addressList':
                    _item = await unpack_list(i)
                else:
                    _item = i
            result.append(str(_item))

        return ';'.join(result) if len(result) > 0 else ''

    results = []

    # распаковка вложенных простых структур типа item: {id: 0, name: 'name'} в item: 'name'
    tqdm_kwargs = {
        'desc': 'JSON -> Pandas',
        'unit': 'row',
        'total': len(json_data),
        'leave': True,
    }
    pbar = None
    if show_pbar:
        pbar = tqdm(**tqdm_kwargs)

    for hotel_data in json_data:
        data_copy = dict()
        for k, v in hotel_data.items():
            value = v
            if isinstance(v, dict):
                value = await unpack_dict(v)
            if isinstance(v, list):
                value = await unpack_list(v)
            data_copy[k] = value
        results.append(data_copy)
        if pbar:
            pbar.update(1)
    if pbar:
        pbar.close()
    return pd.DataFrame(results)


async def dump_json(json_data: list[dict[str, Any]], xlsx_path: str) -> None:
    '''
    Сохранение данных из JSON в XLSX-таблицу

    Args:
        json_data (list[dict[str, Any]]): response['data']
        xlsx_path (str): Путь до файла XLSX
    '''

    loop = asyncio.get_running_loop()

    df = await _json_to_dataframe(json_data, show_pbar=False)
    try:
        func = partial(df.to_excel, xlsx_path)
        await loop.run_in_executor(None, func)
    except Exception:
        raise


def __input_option(options: list[str], msg: str | None = None) -> int:
    '''
    Запрос выбора элемента из списка

    Args:
        options (list[str]): Список элементов
        msg (str|None): Сообщение, выводимое перед списком. По-умолчанию: `None`

    Returns:
        int: Номер выбранного элемента
    '''
    _options = [f'{i + 1}. {options[i]}' for i in range(0, len(options))]
    action = -1
    acceptable_values = list(range(1, len(options) + 1))
    while True:
        try:
            _msg = (
                f'{'\n'.join(_options)}\n'
                f'Введите число от {acceptable_values[0]} до {acceptable_values[-1]}: '
            )
            if msg:
                _msg = f'{msg}\n' + _msg
            action = int(input(_msg))
        except ValueError:
            print(error('Ошибка ввода: нужно ввести число'))
        else:
            if action in acceptable_values:
                break
            else:
                print(error('Ошибка ввода: введенное неверное число'))
    return action


def __dataframe_to_dict(dataframe: pd.DataFrame) -> dict[str, dict]:
    columns = zip(
        dataframe['id'],                         # 0
        dataframe['status'],                     # 1
        dataframe['region'],                     # 2
        dataframe['activationDateTime'],         # 3
        dataframe['updated'],                    # 4
        dataframe['accrArea'],                   # 5
        dataframe['fullName'],                   # 6
        dataframe['photoId'],                    # 7
        dataframe['category'],                   # 8
        dataframe['registerRecord'],             # 9
        dataframe['registerRecordDate'],         # 10
        dataframe['addressList'],                # 11
        dataframe['certificateBeginDate'],       # 12
        dataframe['certificateEndDate'],         # 13
        dataframe['ownerOgrn'],                  # 14
        dataframe['ownerName'],                  # 15
        dataframe['ownerInn'],                   # 16
        dataframe['serviceList'],                # 17
        dataframe['hotelType'],                  # 18
        dataframe['isClassificationAvailable'],  # 19
        dataframe['phone'],                      # 20
        dataframe['email'],                      # 21
        dataframe['ownerPhone'],                 # 22
        dataframe['ownerEmail'],                 # 23
    )
    result = dict()
    for data in columns:
        result[data[0]] = {
            'id': data[0],
            'status': data[1],
            'region': data[2],
            'activationDateTime': data[3],
            'updated': data[4],
            'accrArea': data[5],
            'fullName': data[6],
            'photoId': data[7],
            'category': data[8],
            'registerRecord': data[9],
            'registerRecordDate': data[10],
            'addressList': data[11],
            'certificateBeginDate': data[12],
            'certificateEndDate': data[13],
            'ownerOgrn': data[14],
            'ownerName': data[15],
            'ownerInn': data[16],
            'serviceList': data[17],
            'hotelType': data[18],
            'isClassificationAvailable': data[19],
            'phone': data[20],
            'email': data[21],
            'ownerPhone': data[22],
            'ownerEmail': data[23],
        }
    return result


async def load_new_data(old_xlsx_path: str, dump_results_path: str) -> None:
    # устаревшие данные
    print('Загрузка данных из XLSX...')

    if not Path(old_xlsx_path).exists():
        print(error(f'Не найден файл {old_xlsx_path}'))
        return None

    data = pd.read_excel(old_xlsx_path)
    hotels_old_data = __dataframe_to_dict(data)
    ids_of_old = list(data['id'])

    # новые данные
    print('Получение списка отелей...')
    hotels_new_data = await get_hotels(
        limit=ROWS_LIMIT,
        load_additional_info=False,
        load_from_file=False,
        dump_temp=False,
        dump_results=False
    )
    print(success('Список отелей получен'))
    ids_of_new = list(hotels_new_data.keys())  # список id новых отелей

    # удаление id уже записанных отелей
    for o in ids_of_old:
        if o in ids_of_new:
            ids_of_new.remove(o)

    # доп. данные о старых отелях
    for id, data in hotels_new_data.items():
        if id not in ids_of_new:
            hotels_new_data[id]['phone'] = hotels_old_data[id]['phone']
            hotels_new_data[id]['email'] = hotels_old_data[id]['email']
            hotels_new_data[id]['ownerPhone'] = hotels_old_data[id]['ownerPhone']
            hotels_new_data[id]['ownerEmail'] = hotels_old_data[id]['ownerEmail']

    # заполнение новых дополнительных данных
    if len(ids_of_new) > 0:
        skipped_ids = [1]
        while len(skipped_ids) > 0:
            skipped_ids = await __insert_additional_data(
                hotels_ids=ids_of_new,
                hotels_dict=hotels_new_data,
                dump_temp_path=dump_results_path
            )

        filepath = __get_xlsx_path(directory_path=dump_results_path)
        print(f'Cохранение в файл {filepath}')
        await dump_json(list(hotels_new_data.values()), filepath)
        print(success(f'Сохранено в файл {filepath}'))

        total_result_path = __get_xlsx_path()
        print(f'Cохранение в файл {total_result_path}')
        await dump_json(list(hotels_new_data.values()), total_result_path)
        print(success(f'Сохранено в файл {total_result_path}'))

    else:
        Path(dump_results_path).rmdir()


def __init_current_dir() -> str:
    '''Директория с текущими результатами'''
    now = datetime.now()
    formatted = now.strftime("%Y-%m-%d-%H-%M-%S")
    results_dir_path = Path(XLSX_FILES_DIR_PATH) / formatted
    results_dir_path.mkdir(parents=True, exist_ok=True)
    # absolute = str(results_dir_path)
    return formatted


async def main() -> None:
    action = __input_option(
        msg='Выберите действие:',
        options=[
            'Получение/обновление информации по всем отелям',
            'Получение информации только по новым отелям',
        ]
    )

    if action == 1:
        results_dir_path = __init_current_dir()
        try:
            print('Получение списка отелей...')
            await get_hotels(
                limit=ROWS_LIMIT,
                load_additional_info=True,
                load_from_file=LOAD_FROM_FILE,
                dump_temp=True,
                dump_results=True,
                dump_results_path=results_dir_path
            )

        except Exception as e:
            print(error(f'Ошибка получения списка отелей: {e}'))
    elif action == 2:
        results_dir_path = __init_current_dir()
        # try:
        await load_new_data(
            old_xlsx_path=__get_xlsx_path(),
            dump_results_path=results_dir_path
        )

        # except Exception as e:
        #     print(error(f'Ошибка получения списка отелей: {e}'))


if __name__ == '__main__':
    asyncio.run(main())
