/*
 * MIT License
 *
 * Copyright (c) 2022 FLATIDE LC.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package com.flatide.floodgate.agent.template

import com.flatide.floodgate.ConfigurationManager
import com.flatide.floodgate.FloodgateConstants
import com.flatide.floodgate.agent.Context
import com.flatide.floodgate.agent.flow.rule.MappingRule
import com.flatide.floodgate.agent.flow.rule.MappingRuleItem
import com.flatide.floodgate.agent.meta.MetaManager

import org.apache.logging.log4j.LogManager

import java.nio.file.Files
import java.nio.file.Paths
import java.util.concurrent.ConcurrentHashMap
import java.util.regex.Pattern

class DocumentTemplate private constructor() {
    private var root: TemplatePart? = null

    private fun getPart(name: String): TemplatePart? {
        return this.root?.getPart(name)
    }

    @Suppress("UNCHECKED_CAST")
    fun <T> makeHeader(context: Context, rules: MappingRule, itemList: List<T>?): String {
        val part = getPart("header") ?: return ""
        // header와 footer에서 첫번째 컬럼의 tag name등을 처리하기 위해
        var columnData: T? = null
        if (itemList != null) {
            columnData = itemList[0]
        }
        return processPart(part, context, rules, itemList, columnData, 0)
    }

    @Suppress("UNCHECKED_CAST")
    fun <T> makeFooter(context: Context, rules: MappingRule, itemList: List<T>?): String {
        val part = getPart("footer") ?: return ""
        // header와 footer에서 첫번째 컬럼의 tag name등을 처리하기 위해
        var columnData: T? = null
        if (itemList != null) {
            columnData = itemList[0]
        }
        return processPart(part, context, rules, itemList, columnData, 0)
    }

    fun <T> makeBody(context: Context, rules: MappingRule, itemList: List<T>?, index: Long): String {
        val part = getPart("body") ?: return ""
        return processPart(part, context, rules, itemList, null, index)
    }

    private fun <T> processPart(part: TemplatePart, context: Context, rules: MappingRule, itemList: List<T>?, columnData: T?, index: Long): String {
        val builder = StringBuilder()
        var isTrue = false  // if else 구문을 위한 flag
        for (child in part.children!!) {
            if (child.name.isEmpty()) {    // text only
                var content = child.content
                content = context.evaluate(content)

                builder.append(content)
            } else {    // child Part
                if (child.name == "row") {
                    val row = processRow(child, context, rules, itemList, index)
                    builder.append(row)
                }
                if (child.name == "br") {
                    builder.append("\r\n")
                } else if (child.name == "column") {
                    val column = processColumn(child, context, columnData, rules)
                    builder.append(column)
                } else if (child.name == "if") {
                    var condition: String? = child.getAttribute("condition")
                    if (condition == null) {
                        condition = "false"
                    }

                    if (context.evaluate(condition).equals("true", ignoreCase = true)) {
                        isTrue = true
                        val result = processPart(child, context, rules, itemList, columnData, index)
                        builder.append(result)
                    } else {
                        isTrue = false
                    }
                } else if (child.name == "else") {
                    if (!isTrue) {
                        val result = processPart(child, context, rules, itemList, columnData, index)
                        builder.append(result)
                    }
                } else {
                    // skip
                }
            }
        }

        return builder.toString()
    }

    private fun <T> processRow(part: TemplatePart, context: Context, rules: MappingRule, itemList: List<T>?, index: Long): String {
        var rowDelimiter: String? = part.getAttribute("delimiter")
        if (rowDelimiter == null) {
            rowDelimiter = ""
        }
        rowDelimiter = context.evaluate(rowDelimiter)
        rowDelimiter = rowDelimiter.replace("\\r", "\\s")
        rowDelimiter = rowDelimiter.replace("\\n", "\r\n")

        if (itemList != null) {
            val builder = StringBuilder()
            var idx = index

            for (item in itemList) {
                if (idx > 0) {
                    builder.append(rowDelimiter)
                }
                val applied = processPart(part, context, rules, itemList, item, idx)
                builder.append(applied)
                idx++
            }

            return builder.toString()
        } else {
            return processPart(part, context, rules, null, null, 0)
        }
    }

    @Suppress("UNCHECKED_CAST")
    private fun <T> processColumn(column: TemplatePart, context: Context, columnData: T?, rules: MappingRule): String {
        val builder = StringBuilder()

        var delimiter = column.getAttribute("delimiter")
        delimiter = context.evaluate(delimiter)
        delimiter = delimiter.replace("\\r", "\\s")
        delimiter = delimiter.replace("\\n", "\r\n")

        for (part in column.children!!) {
            if (part.name.isEmpty()) {
                val col = part.content
                var i = 0
                for (item in rules.getRules()) {
                    var result = col
                    if (i > 0) {
                        builder.append(delimiter)
                    }

                    if (col.contains("\$SOURCE\$")) {
                        var source: String? = rules.apply(item, columnData)
                        if (source != null) {
                            source = processConditionalAttributes(column, context, source)

                            if ("true" != column.getAttribute("ignoreType")) {
                                if (item.targetType != MappingRuleItem.RuleType.NUMBER) {
                                    source = "\"" + source + "\""
                                }
                            }

                            if (source != null) {
                                result = result.replace("\$SOURCE\$", source)
                            }
                        }

                        if (source == null) {
                            //logger.info(item.getSourceName() + " is not exist.");
                            //TODO Source가 없을 경우 empty로 계속 진행할 것인지 Exception을 발생시키고 중단할 것인지 결정할 것. 2021.03.15
                            result = ""
                            //throw new Exception(item.getSourceName() + " is not exist.");
                        }
                    }

                    result = result.replace("?SOURCE?", item.sourceName)
                    result = result.replace("?TARGET?", item.targetName)

                    builder.append(result)
                    i++
                }
            }   // 중첩 허용 안함
        }

        return builder.toString()
    }

    private fun processConditionalAttributes(column: TemplatePart, context: Context, value: String?): String? {
        if (value == null) {
            return null
        }

        var currentValue: String = value
        var j = -1
        while (true) {
            val findGroup = HashSet<String>()

            j++
            var condition = column.getAttribute("if", j)
            if (condition.isEmpty()) {
                break
            }

            condition = context.evaluate(condition)
            if (condition.startsWith("regx:")) {
                val regxCondition = condition.substring(5)

                val pattern = Pattern.compile(regxCondition)
                val matcher = pattern.matcher(currentValue)
                while (matcher.find()) {
                    findGroup.add(currentValue.substring(matcher.start(), matcher.end()))
                }
                if (findGroup.size == 0) {
                    continue
                }
            } else if (!condition.equals("true", ignoreCase = true)) {
                continue
            }

            var then = column.getAttribute("then", j)
            if (then.isEmpty()) {
                continue
            }

            if (then.startsWith("replace:")) {
                then = then.substring(8)
                //TODO  다음과 같이 공백을 포함한 파라메터를 처리할 수 있도록 할 것 - 2021.03.08
                //      replace:$ 'pre $ post'
                val replaceParam = then.split(" ".toRegex()).toTypedArray()
                // $를 현재 조작하고 있는 문자열로 변환
                replaceParam[0] = replaceParam[0].replace("$", currentValue)
                replaceParam[1] = replaceParam[1].replace("$", currentValue)

                if (replaceParam[0] == "#") {
                    for (f in findGroup) {
                        val rep = replaceParam[1].replace("#", f)
                        currentValue = currentValue.replace(f, rep)
                    }
                } else {
                    currentValue = currentValue.replace(replaceParam[0], replaceParam[1])
                }
            } else if (then.startsWith("escape:")) {
                then = then.substring(7)
                then = then.replace("$", currentValue)    // $를 현재 조작하고 있는 문자열로 변환

                if (then == "#") {
                    for (f in findGroup) {
                        val rep: String = when (f) {
                            "\n" -> "\\n"
                            "\r" -> "\\r"
                            "\t" -> "\\t"
                            "\b" -> "\\b"
                            else -> "\\" + f
                        }
                        currentValue = currentValue.replace(f, rep)
                    }
                } else {
                    currentValue = currentValue.replace(then, "\\" + then)
                }
            } else {
                then = then.replace("$", currentValue)
                currentValue = then
            }
        }

        return currentValue
    }

    companion object {
        private val logger = LogManager.getLogger(DocumentTemplate::class.java)

        private val templateCache: MutableMap<String, DocumentTemplate> = ConcurrentHashMap()

        /*
         * builtInTemplate : Pre-defined template located in scr/main/resources
         */
        @Suppress("UNCHECKED_CAST")
        fun get(name: String?, builtInTemplate: String, cache: Boolean): DocumentTemplate {
            val effectiveName = name ?: ""

            var documentTemplate: DocumentTemplate? = null
            if (cache) {
                documentTemplate = templateCache[effectiveName]
            }

            if (documentTemplate == null || !cache) {
                documentTemplate = DocumentTemplate()

                var lines: MutableList<String> = ArrayList()

                if (effectiveName.isNotEmpty()) {
                    val table = ConfigurationManager.getString(FloodgateConstants.META_SOURCE_TABLE_FOR_TEMPLATE)!!
                    val templateInfo = MetaManager.read(table, effectiveName)
                    val templateData = templateInfo?.get("DATA") as? Map<String, Any>
                    if (templateData != null) {
                        val read = templateData["TEMPLATE"] as String
                        val split = read.split("\\R".toRegex())
                        for (l in split) {
                            lines.add(l)
                        }
                    }
                } else {
                    //not work for resources folder in executable jar
                    //Path path = Paths.get(builtInTemplate + ".template");
                    //List<String> lines = Files.readAllLines(path);

                    val url = Thread.currentThread().contextClassLoader.getResource(builtInTemplate + ".template")
                    val path = Paths.get(url!!.path)
                    lines = Files.readAllLines(path).toMutableList()

                    /*
                    ClassPathResource resource = new ClassPathResource(builtInTemplate + ".template");
                    InputStreamReader isr = new InputStreamReader(resource.getInputStream(), "UTF-8");
                    BufferedReader br = new BufferedReader(isr);

                    String line;
                    while ((line = br.readLine()) != null) {
                        lines.add(line);
                    }
                    */
                }

                lines = preprocess(lines)!!

                documentTemplate.root = TemplatePart("root", lines)
                //System.out.println(documentTemplate.root.print(0));

                templateCache[effectiveName] = documentTemplate
            }

            return documentTemplate
        }

        /*
            template의 라인 연결(\)를 처리한다
         */
        private fun preprocess(original: MutableList<String>?): MutableList<String>? {
            var lines: MutableList<String>? = null
            var buffer = ""
            var conjunction = false
            if (original != null) {
                lines = ArrayList()
                for (s in original) {
                    var current = s
                    if (current.trim() == "#else") {
                        // intentionally empty
                    }
                    if (current.trim().endsWith("\\")) {
                        if (!conjunction) {
                            conjunction = true
                            lines.add(buffer)
                            buffer = ""
                        }
                        current = current.substring(0, current.lastIndexOf("\\"))
                    } else {
                        if (!conjunction) {
                            lines.add(buffer)
                            buffer = ""
                        } else {
                            conjunction = false
                        }
                    }
                    buffer += current
                }
                if (buffer.isNotEmpty()) {
                    lines.add(buffer)
                }
                /*for( String s: lines) {
                    System.out.println(s);
                }*/
            }

            return lines
        }
    }
}
