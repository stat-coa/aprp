import datetime
import json
import requests


from bs4 import BeautifulSoup
import pandas as pd

from django.conf import settings
from apps.dailytrans.models import DailyTran
from apps.accounts.utils import mail_new_product_once_today
from .abstract import AbstractApi
from .utils import date_transfer


""" 農產品-批發 """
class Api(AbstractApi):
    # Settings
    API_NAME = 'eir030'
    ZFILL = True
    ROC_FORMAT = True
    SEP = '.'

    # Filters
    START_DATE_FILTER = 'StartDate=%s'
    END_DATE_FILTER = 'EndDate=%s'
    SOURCE_FILTER = 'Market=%s'
    CODE_FILTER = 'CropCode=%s'
    Type_Filter = 'TcType=%s'

    def __init__(self, model, config_code, type_id, logger_type_code=None):
        super(Api, self).__init__(
            model=model,
            config_code=config_code,
            type_id=type_id,
            logger='aprp',
            logger_type_code=logger_type_code
        )

    def hook(self, dic):
        for key, value in dic.items():
            if isinstance(value, str):
                dic[key] = value.strip()

        product_code = dic.get('product__code')
        products = self.PRODUCT_QS.filter(code=product_code).all()
        source_name = dic.get('source__name')
        source = self.SOURCE_QS.filter_by_name(source_name).first()
        if products and source:
            trans = [
                DailyTran(
                    product=p,
                    source=source,
                    up_price=dic.get('up_price_x'),
                    mid_price=dic.get('mid_price_x'),
                    low_price=dic.get('low_price_x'),
                    avg_price=dic.get('avg_price_x'),
                    volume=dic.get('volume_x'),
                    date=date_transfer(
                        sep=self.SEP, string=dic.get('date'), roc_format=self.ROC_FORMAT)
                ) for p in products
            ]
            return trans
        else:
            if not products:
                self.LOGGER.warning(
                    'Cannot Match Product: "%s" In Dictionary %s' % (product_code, dic),
                    extra=self.LOGGER_EXTRA
                )
            if not source:
                self.LOGGER.warning(
                    'Cannot Match Source: "%s" In Dictionary %s' % (source_name, dic),
                    extra=self.LOGGER_EXTRA
                )
            return dic
    # Add fallback plan: web crawler for Open Data API outages
    def request(self, start_date=None, end_date=None, source=None, code=None, tc_type=None, provider= "open_data"):
        if provider == "amis_web":
            return self._request_from_amis_web(
                start_date=start_date,
                tc_type=tc_type,
            )

        if provider != "open_data":
            raise ValueError(f'Unsupported provider: {provider}')
        
        url = self.API_URL
        if tc_type:
            url = '&'.join((url, self.Type_Filter % tc_type))

        if start_date:
            if not isinstance(start_date, datetime.date):
                raise NotImplementedError

            start_date_str = date_transfer(
                sep=self.SEP,
                date=start_date,
                roc_format=self.ROC_FORMAT,
                zfill=self.ZFILL
            )

            url = '&'.join((url, self.START_DATE_FILTER % start_date_str))

        if end_date:
            if not isinstance(end_date, datetime.date):
                raise NotImplementedError

            end_date_str = date_transfer(
                sep=self.SEP,
                date=end_date,
                roc_format=self.ROC_FORMAT,
                zfill=self.ZFILL
            )

            url = '&'.join((url, self.END_DATE_FILTER % end_date_str))

        if start_date and end_date and start_date > end_date:
            raise AttributeError

        if source:
            url = '&'.join((url, self.SOURCE_FILTER % source))

        if code:
            url = '&'.join((url, self.CODE_FILTER % code))

        return self.get(url)

    def load(self, response):
        data = []
        if response.text:
            try:
                data = json.loads(response.text)
            except Exception as e:
                self.LOGGER.exception(
                    f'exception: {e}, response: {response.text}', extra=self.LOGGER_EXTRA)
        data = pd.DataFrame(
            data,columns=[
                '上價', '中價', '下價', '平均價', '交易量', '交易日期', '作物代號', '作物名稱', '市場名稱', '種類代碼'
            ]
        )

        self._check_if_new_product_exist(data)

        data = data[data['作物代號'].isin(self.target_items)]

        try:
            if not data.empty:
                self._access_data_from_api(data)
        except Exception as e:
            self.LOGGER.exception(f'exception: {e}, response: {response.text}', extra=self.LOGGER_EXTRA)

    def _access_data_from_api(self, data: pd.DataFrame):
        data_merge = self._compare_data_from_api_and_db(data)
        condition = ((data_merge['avg_price_x'] != data_merge['avg_price_y']) | (
                data_merge['up_price_x'] != data_merge['up_price_y']) | (
                data_merge['low_price_x'] != data_merge['low_price_y']) | (
                data_merge['mid_price_x'] != data_merge['mid_price_y']) | (
                data_merge['volume_x'] != data_merge['volume_y']))
        if not data_merge[condition].empty:
            for _, value in data_merge[condition].fillna('').iterrows():
                try:
                    existed_tran = DailyTran.objects.get(id=int(value['id'] or 0))
                    if value['avg_price_x']:
                        self._update_data(value, existed_tran)
                    else:
                        existed_tran.delete()
                        self.LOGGER.warning(
                            msg=f'The DailyTran data of the product: {value["product__code"]} '
                                f'on {value["date"].strftime("%Y-%m-%d")} '
                                f'from source: {value["source__name"]} with\n'
                                f'up_price: {value["up_price_y"]}\n'
                                f'mid_price: {value["mid_price_y"]}\n'
                                f'low_price: {value["low_price_y"]}\n'
                                f'avg_price: {value["avg_price_y"]}\n'
                                f'volume: {value["volume_y"]} has been deleted.')
                except Exception as e:
                    self._save_new_data(value)

    def _compare_data_from_api_and_db(self, data: pd.DataFrame):
        columns = {
            '上價': 'up_price',
            '中價': 'mid_price',
            '下價': 'low_price',
            '平均價': 'avg_price',
            '交易量': 'volume',
            '作物代號': 'product__code',
            '市場名稱': 'source__name',
            '交易日期': 'date',
            '種類代碼': 'Tc_type'
        }
        data.rename(columns=columns, inplace=True)
        data['date'] = data['date'].apply(lambda x: datetime.datetime.strptime(
            (str(int(x.split('.')[0]) + 1911) + x[len(str(x.split('.')[0])):])
            .replace('.', '-'), '%Y-%m-%d').date())
        data['source__name'] = data['source__name'].str.replace('台', '臺')
        data['product__code'] = data['product__code'].astype(str)

        data_db = DailyTran.objects.filter(
            date=data['date'].iloc[0], product__type=1, product__config=self.CONFIG
        )
        data_db = pd.DataFrame(list(data_db.values(
            'id', 'product__id', 'product__code', 'up_price', 'mid_price', 'low_price', 'avg_price', 'volume', 'date', 'source__name'
        ))) \
            if data_db else pd.DataFrame(
            columns=['id', 'product__id', 'product__code', 'up_price', 'mid_price','low_price', 'avg_price', 'volume', 'date', 'source__name']
        )

        return data.merge(
            data_db, on=['date', 'product__code', 'source__name'],
            how='outer')

    def _update_data(self, value, existed_tran):
        existed_tran.up_price = value['up_price_x']
        existed_tran.mid_price = value['mid_price_x']
        existed_tran.low_price = value['low_price_x']
        existed_tran.avg_price = value['avg_price_x']
        existed_tran.volume = value['volume_x']
        existed_tran.save()
        self.LOGGER.info(
            msg=f'The data of the product: {value["product__code"]} on'
                f' {value["date"].strftime("%Y-%m-%d")} has been updated.')

    def _save_new_data(self, value):
        products = self.MODEL.objects.filter(code=value['product__code'])
        source = self.SOURCE_QS.filter_by_name(value['source__name']).first()
        new_trans = [DailyTran(
            product=product,
            source=source,
            up_price=value['up_price_x'],
            mid_price=value['mid_price_x'],
            low_price=value['low_price_x'],
            avg_price=value['avg_price_x'],
            volume=value['volume_x'],
            date=value['date']
        ) for product in products]
        DailyTran.objects.bulk_create(new_trans)
        

    def _check_if_new_product_exist(self, data: pd.DataFrame):
        """
        Check if there's new product from API that DB doesn't have.
        """
        # 正規化成大寫、去空白，避免 'rest' / 'REST' / ' Rest ' 等差異
        api_codes_series = data["作物代號"].astype(str).str.strip().str.upper()
        api_codes = set(api_codes_series)

        db_codes = {str(x).strip().upper() for x in self.target_items}

        # relative complement of DB's codes in API's codes  
        new_codes_on_api = api_codes - db_codes

        # 只在這裡排除批發市場之休市代碼，不影響其他流程
        new_codes_on_api.discard("REST")
        if new_codes_on_api:
            # print(new_codes_on_api)
            tmp = (
                data.assign(_code=data["作物代號"].astype(str).str.strip().str.upper())
                    .dropna(subset=["_code"])
            )
            # 只保留 code 與 name
            tmp = tmp[["_code", "作物名稱"]].drop_duplicates()
            code_to_name = dict(zip(tmp["_code"], tmp["作物名稱"].astype(str)))

            # 若 API 沒提供名稱，預設空字串（或可改成和代碼相同）
            sorted_new_codes = sorted(new_codes_on_api)
            new_names = [code_to_name.get(c, "") for c in sorted_new_codes]
            mailed = mail_new_product_once_today(self.API_NAME, self.CONFIG.code, self.CONFIG.name, self.TYPE.id, self.TYPE.name, sorted_new_codes, new_names)
            self.LOGGER.info("mailed_today=%s codes=%s", mailed, sorted_new_codes, extra=self.LOGGER_EXTRA)

    def _request_from_amis_web(self, start_date, tc_type):
        """
        有時開放資料集會出問題，所以使用爬蟲進行資料爬取
        網址 https://amis.afa.gov.tw/veg/VegProdDayTransInfo.aspx 
        該網頁只能"單筆日期查詢" -> 需用迴圈 方式進行 一天一天地查詢
        """
        url = settings.AMIS_WHOLESALE_URLS.get(tc_type)
        if not url:
            raise ValueError(f'Unsupported tc_type: {tc_type}')

        query_date = date_transfer(sep='/', date=start_date, roc_format=True, zfill=True, )

        # Prepare Request headers
        user_agent = getattr(settings, 'USER_AGENT', '') or 'Mozilla/5.0'
        session = requests.Session()
        headers = {
            'User-Agent': user_agent,
            'Accept': 'text/html,application/xhtml+xml',
        }


        # Prepare Payload
        # Get Cookie、VIEWSTATE fomr first request
        page_response = session.get(url, headers=headers, timeout=(10, 30),)
        soup = BeautifulSoup(page_response.text, 'html.parser')

        # Hidden fields
        payload = {
            element['name']: element.get('value', '')
            for element in soup.select('input[type="hidden"][name]')
        }

        if '__VIEWSTATE' not in payload:
            print("AMIS page does not contain __VIEWSTATE'")
            raise RuntimeError('AMIS page does not contain __VIEWSTATE')
            
        def form_value(name, default=''):
            element = soup.find(attrs={'name': name})
            return element.get('value', default) if element else default


        # Get other parameters for payload
        payload.update({
            'ctl00$contentPlaceHolder$ucDateScope$rblDateScope': 'D',
            'ctl00$contentPlaceHolder$ucSolarLunar$radlSolarLunar': 'S',
            'ctl00$contentPlaceHolder$txtSTransDate': query_date,
            'ctl00$contentPlaceHolder$txtETransDate': query_date,
            'ctl00$contentPlaceHolder$txtMarket': form_value(
                'ctl00$contentPlaceHolder$txtMarket',
                '全部市場',
            ),
            'ctl00$contentPlaceHolder$hfldMarketNo': 'ALL',
            'ctl00$contentPlaceHolder$txtProduct': form_value(
                'ctl00$contentPlaceHolder$txtProduct',
                '全部產品',
            ),
            'ctl00$contentPlaceHolder$hfldProductNo': 'ALL',
            'ctl00$contentPlaceHolder$hfldProductType': 'A',
            '__EVENTTARGET': '',
            '__EVENTARGUMENT': '',
            'ctl00$contentPlaceHolder$btnQuery': form_value(
                'ctl00$contentPlaceHolder$btnQuery',
                '查詢',
            ),
        })
        # 不使用 ASP.NET AJAX partial response，要求完整 HTML
        payload.pop('ctl00$ScriptManager_Master', None)
        payload.pop('__ASYNCPOST', None)


        # 2nd request: POST request
        result_response = session.post(
            url,
            data=payload,       # 注意：不是 json=payload: 因為這是 application/x-www-form-urlencoded，不是 JSON API。
            headers={
                **headers,
                'Origin': 'https://amis.afa.gov.tw',
                'Referer': url,
            },
            timeout=(10, 60),
        )
        result_response.raise_for_status()
        
        self.LOGGER_EXTRA['request_url'] = result_response.request.url

        rows = self._parse_amis_table(response=result_response, query_date=start_date, tc_type=tc_type,)

        # Wrap JSON response the load() method expect
        response = requests.Response()
        response.status_code = 200
        response.encoding = 'utf-8'
        response._content = json.dumps(
            rows,
            ensure_ascii=False,
        ).encode('utf-8')
        response.url = result_response.url
        response.request = result_response.request


        return response

    def  _parse_amis_table(self, response, query_date, tc_type):
        # AJAX response 有時會被 requests 判斷為 ISO-8859-1
        # 轉換為 utf-8
        if (
            not response.encoding
            or response.encoding.lower() == 'iso-8859-1'
        ):
            response.encoding = 'utf-8'
        response_text = response.text
        # ASP.NET AJAX delta response
        panel_marker = (
            '|updatePanel|'
            'ctl00_contentPlaceHolder_updatePanelMain|'
        )
        next_record_marker = '|0|hiddenField|__EVENTTARGET|'
        print("進行AJAX定位")
        # AJAX 定位
        if panel_marker in response_text:
            print("panel_marker 的 index: ", response_text.index(panel_marker))
            panel_start = (
                response_text.index(panel_marker)
                + len(panel_marker)
            )
            print(panel_marker)
            panel_end = response_text.find(
                next_record_marker,
                panel_start,
            )

            if panel_end == -1:
                raise RuntimeError(
                    'Cannot find the end of AMIS update panel'
                )

            html = response_text[panel_start:panel_end]
        else:
            # 相容未來可能回傳完整 HTML 的情況
            html = response_text


        # 解析 html
        soup = BeautifulSoup(html, 'html.parser')


        # 轉換成跟之前依樣的 date 情形
        roc_date = date_transfer(
            sep='.',
            date=query_date,
            roc_format=True,
            zfill=True,
        )

        # Find dataset table
        result_table = None
        for table in soup.find_all('table'):
            # Find every row by getting "tr"
            first_row = table.find('tr')
            if not first_row:
                continue

            # In row area, find all header by getting "td"
            headers = [
                cell.get_text(' ', strip=True)
                for cell in first_row.find_all(
                    ['td', 'th'],
                    recursive=False,
                )
            ]

            # Get key dataset table with headers "市場", "產品", "上價", "中價", "下價" etc.
            if headers[:5] == ['市場', '產品', '上價', '中價', '下價',]:
                result_table = table
                break


        if result_table is None:
            page_text = soup.get_text(' ', strip=True)

            if '查無資料' in page_text or '無交易資料' in page_text:
                return []

            raise RuntimeError(
                'Cannot find AMIS transaction table'
            )

        def to_float(value):
            value = (
                value
                .replace(',', '')
                .replace('\xa0', '')
                .strip()
            )

            if value in ('', '-', '--'):
                return None

            return float(value)

        rows = []
        # Get data from every row in key dataset table
        for table_row in result_table.select('tr.main_main, tr.main_main_02'):
            cells = table_row.find_all(
                'td',
                recursive=False,
            )

            # 正常資料固定九欄
            if len(cells) != 9:
                continue

            market_text = cells[0].get_text(' ', strip=True)

            # 排除「小計」列
            if cells[0].get('colspan') or market_text == '小計':
                continue

            product_text = cells[1].get_text(' ', strip=True)

            market_parts = market_text.split(maxsplit=1)
            product_parts = product_text.split(maxsplit=1)

            if len(market_parts) != 2 or len(product_parts) != 2:
                self.LOGGER.warning(
                    'Cannot parse AMIS row: market=%s, product=%s',
                    market_text,
                    product_text,
                    extra=self.LOGGER_EXTRA,
                )
                continue

            market_code, market_name = market_parts
            product_code, product_name = product_parts

            market_name = (
                market_name
                .replace('\u3000', '')
                .strip()
            )

            avg_price = to_float(
                cells[5].get_text(' ', strip=True)
            )

            
            rows.append({
                '上價': to_float(
                    cells[2].get_text(' ', strip=True)
                ),
                '中價': to_float(
                    cells[3].get_text(' ', strip=True)
                ),
                '下價': to_float(
                    cells[4].get_text(' ', strip=True)
                ),
                '平均價': avg_price,
                '交易量': to_float(
                    cells[7].get_text(' ', strip=True)
                ),
                '交易日期': roc_date,
                '作物代號': product_code.strip(),
                '作物名稱': product_name.strip(),
                '市場名稱': market_name.strip(),
                '種類代碼': tc_type,
            })

        print("抓取資料數目: ", len(rows))

        if not rows:
            raise RuntimeError(
                'AMIS table was found, but no detail rows were parsed'
            )
        self.LOGGER.info(
            'Web Crawler: Parsed %s AMIS wholesale rows for %s',
            len(rows),
            roc_date,
            extra=self.LOGGER_EXTRA,
        )

        return rows