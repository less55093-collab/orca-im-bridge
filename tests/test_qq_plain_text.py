import unittest

from orca_im_bridge.qq.plain_text import plain_text


class PlainTextTests(unittest.TestCase):
    def test_paragraphs_headings_rules_and_lists(self):
        text = (
            "# 概览\n\n\n\n> ### **重点**\n> > 明细\n---\n***\n___\n"
            "* 一\n+ 二\n- 三\n1. 四\n\n====================\n#tag\n####### text"
        )
        self.assertEqual(
            plain_text(text),
            "概览\n\n重点\n明细\n\n- 一\n- 二\n- 三\n1. 四\n\n====================\n#tag\n####### text",
        )
        self.assertEqual(plain_text("---\n\n***"), "")

    def test_combined_emphasis(self):
        self.assertEqual(
            plain_text("请看**要点**：__text__，*斜体* _italic_ ~~旧~~ ~~**撤销**~~ ***注意***"),
            "请看要点：text，斜体 italic 旧 撤销 注意",
        )
        self.assertEqual(plain_text("**[*说明*](https://example.org)**"), "说明: https://example.org")

    def test_inline_code_is_opaque(self):
        raw = "**x** __y__ _z_ *a* ~~b~~ # > /a_b/*/c [note](file:///a) https://example.org/_b_"
        self.assertEqual(plain_text("**`" + raw + "`**"), raw)
        self.assertEqual(plain_text("``a ` b`` 和 `*c*`"), "a ` b 和 *c*")
        self.assertEqual(plain_text("```**x**```"), "**x**")
        self.assertEqual(plain_text("\x00 `**a**` \x00"), "\x00 **a** \x00")
        self.assertEqual(plain_text("[x](a\x00b) `**a**`"), "[x](a\x00b) **a**")
        self.assertEqual(plain_text("\x01 **标题** `\x00`"), "\x01 标题 \x00")

    def test_code_blocks_preserve_indentation_symbols_and_blank_lines(self):
        code = "\n    # **comment**  \n\tfoo_bar = 2 * 3 * 4\n\n\n> ~~x~~\n---\n|a|b|\n|-|-|\n`x`\n"
        self.assertEqual(plain_text("```python\n" + code + "\n```"), code)
        self.assertEqual(
            plain_text("### 前\n````\n  x\n```\n````\n**后**"),
            "前\n  x\n```\n后",
        )
        self.assertEqual(plain_text("~~~py\n  # a\n~~~"), "  # a")
        self.assertEqual(plain_text("```\n  *unclosed*"), "  *unclosed*")
        self.assertEqual(
            plain_text("> ```python\n>     # **literal**\n> > x\n> ```\n> **说明**"),
            "    # **literal**\n> x\n说明",
        )

    def test_links_and_images(self):
        url = "https://example.org/a_(b)/x_y*z?q=foo_bar&n=1#part"
        for raw, expected in [
            ("[报告](file:///folder/a b.pdf)", "报告"),
            ("[`名字`](file://host/x)", "名字"),
            ("[](file:///ignored)", ""),
            (f"[{url}]({url})", url),
            (f"[查看]({url})", "查看: " + url),
            ("[文档](http://example.org)", "文档: http://example.org"),
            (f"![图片]({url})", "图片"),
            (f"![]({url})", url),
            ("![](file:///ignored)", ""),
            ("![预览](images/demo.png)", "预览"),
            ("![](images/demo.png)", ""),
            (f"**{url}**", url),
        ]:
            with self.subTest(raw=raw):
                self.assertEqual(plain_text(raw), expected)

    def test_data_is_not_formatting(self):
        data = (
            "https://example.com/a_b_c/*a*/_b_?x=**test**\n"
            "first_last+tag@example.org _first_@example.org\n"
            "foo_bar_baz __init__ orca_im_bridge a__b__c __name__\n"
            "2 * 3 * 4   2*3*4   2 ** 3 ** 4\n"
            "pass_A*B*C_xyz 532604******3042\n"
            "密码：_example_ 2FA: ABCD2345EFGH\n"
            "token=**example**\n"
            "===================="
        )
        self.assertEqual(plain_text(data), data)
        self.assertEqual(plain_text("**密码**：_example_"), "密码：_example_")
        self.assertEqual(plain_text("[QQ_FILE:/outbox/**raw**/_test_.txt]"), "[QQ_FILE:/outbox/**raw**/_test_.txt]")

    def test_table_with_inline_content_and_alignment(self):
        self.assertEqual(
            plain_text(
                "## 结果\n| **名称** | 内容 |\n| :--- | ---: |\n"
                "| A | `x | y` |\n| *B* | [链接](https://example.org) |\n\n完成"
            ),
            "结果\n名称：A；内容：x | y\n名称：B；内容：链接: https://example.org\n\n完成",
        )
        self.assertEqual(plain_text("A | B\n---|:---:\n1 | 2\n3 | 4"), "A：1；B：2\nA：3；B：4")

    def test_secret_fields_in_tables_keep_literal_values(self):
        self.assertEqual(
            plain_text("字段 | 值\n---|---\n**密码** | x_*abc*_y\n2FA | `_sample_`"),
            "字段：密码；值：x_*abc*_y\n字段：2FA；值：_sample_",
        )
        self.assertEqual(plain_text("| Token |\n| --- |\n| **sample** |"), "Token：**sample**")

    def test_regular_pipes_are_not_tables(self):
        for text in ("A | B", "A ｜ B", "A | B\n1 | 2", "a | b\n---|---|---\n1|2|3", "| a | b |"):
            self.assertEqual(plain_text(text), text)

    def test_compound_secret_headers_and_keys(self):
        self.assertEqual(
            plain_text(
                "字段 | 值\n---|---\n登录密码 | Abc_*123*_!@#\n初始密码 | x_*abc*_y\n"
                "2FA 密钥 | _abcd_\nAPI Token | `start**x**\n口令 | ``a ` *b*``"
            ),
            "字段：登录密码；值：Abc_*123*_!@#\n字段：初始密码；值：x_*abc*_y\n"
            "字段：2FA 密钥；值：_abcd_\n字段：API Token；值：`start**x**\n字段：口令；值：a ` *b*",
        )
        self.assertEqual(
            plain_text("| 登录密码 | 2FA 密钥 | API Token |\n| --- | --- | --- |\n| x_*abc*_y | **secret** | _tok_ |"),
            "登录密码：x_*abc*_y；2FA 密钥：**secret**；API Token：_tok_",
        )
        self.assertEqual(
            plain_text("A | B | C\n---|---|---\nsecret | **正常** | _普通_\n1 | 密码 | *说明*"),
            "A：secret；B：正常；C：普通\nA：1；B：密码；C：说明",
        )

    def test_emphasis_next_to_ascii_and_split_or_literal_stars(self):
        for source, expected in [
            ("约30**天**到期，共5**个**文件，第1**步**", "约30天到期，共5个文件，第1步"),
            ("QQ**纯文本**改造，**重点**API接口", "QQ纯文本改造，重点API接口"),
            ("原价100~~元~~，QQ~~旧版~~上线 A~~old~~B", "原价100元，QQ旧版上线 AoldB"),
            ("***重点**提示*，***重点*提示**", "重点提示，重点提示"),
            ("**成本 *2**，**注：*仅限今日**", "成本 *2，注：*仅限今日"),
            ("**成本 *2 + *3**，**外*内*外**", "成本 *2 + *3，外内外"),
            ("**外 *内***，*外 **内***", "外 内，外 内"),
            ("约30**天**到期，请使用**Codex**登录，详见[说明文档](file:///guide.md)和**https://example.org**。",
             "约30天到期，请使用Codex登录，详见说明文档和https://example.org。"),
        ]:
            with self.subTest(source=source):
                self.assertEqual(plain_text(source), expected)
        data = "foo_bar_baz a__b__c 2*3*4 pass_A*B*C_xyz 2**3**4"
        self.assertEqual(plain_text(data), data)

    def test_inline_secret_stops_before_links_images_and_chinese_punctuation(self):
        for source, expected in [
            ("密码：详见[账号文档](file:///guide.md)", "密码：详见账号文档"),
            ("2FA：[2fa.fun](https://2fa.fun)", "2FA：2fa.fun: https://2fa.fun"),
            ("密钥：见![图片](file:///sample.png)", "密钥：见图片"),
            ("密码：暂未设置，请点击**这里**设置", "密码：暂未设置，请点击这里设置"),
            ("2FA：ABCD2345，**请勿泄露**", "2FA：ABCD2345，请勿泄露"),
            ("token=**example**；登录密码：A[1]*b*!。**完成**", "token=**example**；登录密码：A[1]*b*!。完成"),
        ]:
            with self.subTest(source=source):
                self.assertEqual(plain_text(source), expected)
        for char in "，。！？；（）【】「」、":
            self.assertEqual(plain_text(f"密码：_value_{char}**提示**"), f"密码：_value_{char}提示")

    def test_url_boundaries_and_underscore_email(self):
        for source, expected in [
            ("**官网：https://example.com**", "官网：https://example.com"),
            ("（**https://example.com**）", "（https://example.com）"),
            ("**https://example.com**、**https://2fa.fun**：见详情", "https://example.com、https://2fa.fun：见详情"),
            ("打开 https://2fa.fun（**推荐**）查看", "打开 https://2fa.fun（推荐）查看"),
            ("(**https://example.org/x_(a)**) **说明**", "(https://example.org/x_(a)) 说明"),
            ("**文档 (https://example.org/_x_/*a*)**", "文档 (https://example.org/_x_/*a*)"),
            ("**https://example.org/x_(a_(b))**", "https://example.org/x_(a_(b))"),
            ("https://example.org/_path_，_提示_", "https://example.org/_path_，提示"),
            ("https://example.org/a_b/**test**，**加粗**", "https://example.org/a_b/**test**，加粗"),
            ("__邮箱：user@example.com__，user@example.com__bold__", "邮箱：user@example.com，user@example.combold"),
        ]:
            with self.subTest(source=source):
                self.assertEqual(plain_text(source), expected)
        data = "__admin__@example.com __user_1__@example.com https://example.org/a_b/*c*/?k=**x**"
        self.assertEqual(plain_text(data), data)

    def test_table_empty_first_column_escapes_and_long_code_spans(self):
        self.assertEqual(plain_text("A | B\n---|---\n | 2"), "B：2")
        self.assertEqual(plain_text("| A | B |\n|---|---|\n| | 2 |"), "B：2")
        self.assertEqual(
            plain_text(
                "| 项目 | 值 |\n|---|---|\n| 正则 | a \\| b |\n| 登录密码 | x\\|*a* |\n"
                "| 命令 | ``echo `a` | cat`` |\n| 命令 | ```a \\| ``b`` | c``` |"
            ),
            "项目：正则；值：a | b\n项目：登录密码；值：x|*a*\n"
            "项目：命令；值：echo `a` | cat\n项目：命令；值：a \\| ``b`` | c",
        )

    def test_fence_boundaries_quotes_and_line_endings(self):
        for source, expected in [
            ("~~~**重点**~~~\n下一行**加粗**", "~~~重点~~~\n下一行加粗"),
            ("```md\n示例\n    ```\n    code\n    ```\n末尾\n   ``` \t", "示例\n    ```\n    code\n    ```\n末尾"),
            ("> ```python\n> a = 1\n>\n> b = 2\n>```\n> **结论**", "a = 1\n\nb = 2\n结论"),
            ("> > ~~~py\n>> > x\n>>~~~\n**结果**", "> x\n结果"),
            ("```py\r\nx = 1\ry = 2\r\n```\r\n**ok**", "x = 1\ny = 2\nok"),
        ]:
            with self.subTest(source=source):
                self.assertEqual(plain_text(source), expected)

    def test_spaced_rules_are_not_list_items(self):
        self.assertEqual(plain_text("前\n* * *\n中\n- - -\n下\n_ _ _\n尾"), "前\n\n中\n\n下\n\n尾")
        self.assertEqual(plain_text("===\n* 普通列表"), "===\n- 普通列表")

    def test_quoted_table(self):
        self.assertEqual(plain_text("> | A | B |\n> | --- | --- |\n> | 1 | 2 |"), "A：1；B：2")
        self.assertEqual(plain_text("> > A | B\n>>---|---\n>> | 2\nA | B"), "B：2\nA | B")

    def test_url_markers_inside_matching_emphasis(self):
        for content, mark in [
            ("打开 https://example.org/a?k=**x** 查看", "**"),
            ("说明：https://example.org/path_1_ 查看", "_"),
            ("文档 (https://example.org/_x_/*a*)", "*"),
            ("文档 (https://example.org/_x_)", "_"),
            ("文档 (https://example.org/trailing_)", "_"),
            ("文档 (说明见 https://example.org/trailing*)", "*"),
            ("文档 (参考 (示例) https://example.org/trailing**)", "**"),
            ("打开 https://example.org/~~v~~ 查看", "~~"),
            ("打开 https://example.org/__id__ 查看", "__"),
            ("官网：https://example.org/a_b_c", "**"),
        ]:
            with self.subTest(content=content):
                self.assertEqual(plain_text(mark + content + mark), content)
        self.assertEqual(plain_text("(**官网：https://example.org**)"), "(官网：https://example.org)")

    def test_sensitive_cells_render_links_but_preserve_literal_data(self):
        for key, raw, expected in [
            ("密码文档", "[查看](file:///example/guide.md)", "查看"),
            ("2FA 网站", "[2fa.fun](https://2fa.fun)", "2fa.fun: https://2fa.fun"),
            ("密码", "详见[文档](file://host/doc.md)", "详见文档"),
            ("密钥", "![预览](file:///sample.png) ![](https://example.org/a)", "预览 https://example.org/a"),
            ("API Token", "**secret** [说明](http://example.org)", "**secret** 说明: http://example.org"),
            ("密码", "_tok_ Abc_*123*_!@# [说明](file:///doc)", "_tok_ Abc_*123*_!@# 说明"),
            ("初始密码", "`start**x** [说明](file:///doc)", "`start**x** 说明"),
            ("密钥", "`[字面](file:///x)`", "[字面](file:///x)"),
            ("密钥", "``[示例](file:///x)`` [说明](file:///doc)", "``[示例](file:///x)`` 说明"),
        ]:
            with self.subTest(raw=raw):
                self.assertEqual(
                    plain_text(f"| 项目 | 内容 |\n| --- | --- |\n| {key} | {raw} |"),
                    f"项目：{key}；内容：{expected}",
                )
                self.assertEqual(plain_text(f"| {key} |\n| --- |\n| {raw} |"), f"{key}：{expected}")

    def test_unicode_identifiers_retain_underscores(self):
        for raw in [
            "报告_2026_01.pdf 和 报告_2026_02.pdf",
            "数据_v1.csv、数据_v2.csv",
            "用户_id 和 订单_id",
            "测试_1.py 和 测试_2.py",
            "a_中文 和 b_中文",
            "var_1_，var_2_",
            "表__编号、订单__编号、字段___值、用户___值",
        ]:
            with self.subTest(raw=raw):
                self.assertEqual(plain_text(raw), raw)
        self.assertEqual(plain_text("用户_id，__重点__，数据_v1.csv"), "用户_id，重点，数据_v1.csv")

    def test_emphasis_around_compound_credential_labels(self):
        for content in [
            "登录密码：123456", "登录密码：_abc_", "初始密码：Abc_*123*_!@#",
            "API Token：sk_test_123", "2FA 密钥：ABCD2345", "账号：a@b.com，密码：123456", "(密码：_abc_)",
        ]:
            with self.subTest(content=content):
                self.assertEqual(plain_text(f"**{content}**，**请妥善保管**"), f"{content}，请妥善保管")
        for mark in ("*", "**", "***", "_", "__", "~~"):
            with self.subTest(mark=mark):
                self.assertEqual(plain_text(f"{mark}登录密码：123456{mark}"), "登录密码：123456")
                self.assertEqual(plain_text(f"密码：123456{mark}，**提示**"), f"密码：123456{mark}，提示")
                self.assertEqual(plain_text(f"密码：{mark}example{mark}"), f"密码：{mark}example{mark}")

    def test_leading_underscores_in_names_and_paths(self):
        for raw in [
            "已更新：_项目信息.md、_项目信息规范.md",
            "方法：_prepare_reply、_strip_emphasis、_sensitive_cell",
            "路径：/_tmp/_cache/_out.txt",
            "变量 __x、__y 和 __z",
            "字段：_id/_name/_type，参数：_a,_b",
        ]:
            with self.subTest(raw=raw):
                self.assertEqual(plain_text(raw), raw)
        self.assertEqual(plain_text("配置：_foo、_bar，_注意_"), "配置：_foo、_bar，注意")

    def test_credentials_before_ascii_punctuation(self):
        for raw, expected in [
            ("(**登录密码：123456**)，**请妥善保管**", "(登录密码：123456)，请妥善保管"),
            ("(**登录密码：123456**)", "(登录密码：123456)"),
            ("(**登录密码：pass(1)**)", "(登录密码：pass(1))"),
            ("密码：pass(1**)", "密码：pass(1**)"),
            ("密码：123456**", "密码：123456**"),
            ("密码：Abc_*123*_!@#", "密码：Abc_*123*_!@#"),
        ]:
            with self.subTest(raw=raw):
                self.assertEqual(plain_text(raw), expected)
        for char in ".,;:!?":
            with self.subTest(char=char):
                self.assertEqual(
                    plain_text(f"**登录密码：123456**{char}**请妥善保管**"), f"登录密码：123456{char}请妥善保管"
                )
                self.assertEqual(plain_text(f"**登录密码：123456**{char}"), f"登录密码：123456{char}")

    def test_formatted_labels_inside_sensitive_cells(self):
        self.assertEqual(
            plain_text(
                "项目 | 内容\n---|---\n密码文档 | _tok_ [**查看**](file:///p.md)\n"
                "2FA 网站 | [`2fa.fun`](https://2fa.fun)"
            ),
            "项目：密码文档；内容：_tok_ 查看\n项目：2FA 网站；内容：https://2fa.fun",
        )

    def test_nested_emphasis_without_spaces(self):
        for raw, expected in [
            ("*内容**重点***", "内容重点"),
            ("*QQ**纯文本***", "QQ纯文本"),
            ("*前**中** 后*", "前中 后"),
            ("*外 **内***", "外 内"),
            ("***重点**提示*", "重点提示"),
        ]:
            with self.subTest(raw=raw):
                self.assertEqual(plain_text(raw), expected)

    def test_fence_info_can_contain_the_other_marker(self):
        for opening, closing in [("```sh ~foo", "```"), ("~~~sh `foo`", "~~~")]:
            with self.subTest(opening=opening):
                self.assertEqual(
                    plain_text(f"{opening}\n  # **literal**\n{closing}\n**结束**"), "  # **literal**\n结束"
                )
