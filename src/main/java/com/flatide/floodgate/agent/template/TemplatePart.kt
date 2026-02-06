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

class TemplatePart(tag: String?, lines: MutableList<String>?) {
    var name: String = ""

    var attribute: MutableMap<String, MutableList<String>> = HashMap()

    var content: String = ""

    var children: MutableList<TemplatePart>? = null

    init {
        if (tag == null || tag.isEmpty()) {
            val builder = StringBuilder()
            for (line in lines!!) builder.append(line + "\n")
            this.content = builder.toString()

            this.content = this.content.substring(0, this.content.lastIndexOf("\n"))
        } else {
            val trimmedTag = tag.trim()
            val tags = tokenize(trimmedTag)
            if (tags.size > 0) {
                this.name = tags.removeAt(0)
            }
            for (t in tags) {
                val keyValue = t.split("=".toRegex())
                if (keyValue.size != 2) {
                    println("Invalid Tag Parameter Format : $trimmedTag ### $t")
                    continue
                }
                var values = this.attribute[keyValue[0]]
                if (values == null) {
                    values = ArrayList()
                }
                values.add(keyValue[1])
                this.attribute[keyValue[0]] = values
            }

            this.children = ArrayList()

            val temp = ArrayList<String>()

            if (lines != null) {
                //  if~else~end 구조에서 else는 end와 else가 중첩되어 있는 것과 같으므로
                //  if를 처리할 때 flag를 설정하여 else가 한번은 end로, 한번은 else로
                //  처리될 수 있도록 한다.
                //  if~end~else~end의 축약형태를 지원하기 위함
                var expectElse = false
                while (lines.size > 0) {
                    val cur = lines.removeAt(0)
                    if (cur.trim().startsWith("#")) {
                        val inner = cur.trim().substring(1)
                        if (inner.trim().startsWith("#")) {   // # escape
                            temp.add(inner)
                        } else if (inner.startsWith("else") && !expectElse) {
                            // if 블럭을 끝내고 else를 다시 처리하기 위해
                            lines.add(0, "#else")
                            break
                        } else if (inner == "end") {
                            break
                        } else {
                            expectElse = false

                            if (temp.size > 0) {
                                val part = TemplatePart("", ArrayList(temp))
                                this.children!!.add(part)
                            }
                            val part: TemplatePart
                            if (inner == "br") {
                                part = TemplatePart(inner, null)
                            } else {
                                if (inner.startsWith("if")) {
                                    // else 블럭을 처리하기 위해
                                    expectElse = true
                                }
                                part = TemplatePart(inner, lines)
                            }
                            this.children!!.add(part)
                            temp.clear()
                        }
                    } else {
                        temp.add(cur)
                    }
                }
                if (temp.size > 0) {
                    val part = TemplatePart("", ArrayList(temp))
                    this.children!!.add(part)
                }
            }
        }
    }

    fun getAttributes(key: String): List<String>? {
        return this.attribute[key]
    }

    fun getAttribute(key: String): String {
        return getAttribute(key, 0)
    }

    fun getAttribute(key: String, index: Int): String {
        val value = this.attribute[key]
        var result = ""
        if (value != null) {
            if (index < value.size) {
                result = value[index]
            }
        }
        return result
    }

    fun getPart(name: String): TemplatePart? {
        if (this.children == null) return null
        for (part in this.children!!) {
            if (part.name == name) {
                return part
            }
        }

        return null
    }

    fun tokenize(str: String): MutableList<String> {
        var state = 0

        var i = 0
        var token = StringBuilder()
        val result = ArrayList<String>()
        while (i < str.length) {
            val ch = str[i]
            if (ch == '\\') {
                i++
                if (i < str.length) {
                    val next = str[i]
                    if (next != '\\' && next != '\"' && next != '\'') {
                        if (next == 'n' || next == 'r' || next == 't' || next == 'b') {
                            when (next) {
                                'n' -> token.append('\n')
                                'r' -> token.append('\r')
                                't' -> token.append('\t')
                                'b' -> token.append('\b')
                            }
                            i++
                            continue
                        } else {
                            token.append(ch)
                        }
                    }
                    token.append(next)
                }
                i++
                continue
            }
            when (state) {
                0 -> { // normal
                    if (ch == '"') {
                        state = 1
                    } else if (ch == '\'') {
                        state = 2
                    } else if (ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r') {
                        if (token.isNotEmpty()) {
                            result.add(token.toString())
                        }
                        token = StringBuilder()
                    } else {
                        token.append(ch)
                    }
                }
                1 -> { // in Double Quotes
                    if (ch == '"') {
                        result.add(token.toString())
                        token = StringBuilder()
                        state = 0
                    } else {
                        token.append(ch)
                    }
                }
                2 -> { // in Single Quotes
                    if (ch == '\'') {
                        result.add(token.toString())
                        token = StringBuilder()
                        state = 0
                    } else {
                        token.append(ch)
                    }
                }
            }

            i++
        }
        if (token.isNotEmpty()) {
            result.add(token.toString())
        }

        return result
    }

    fun print(depth: Int): String {
        var result = ""
        if (this.name.isEmpty()) {
            result += this.content + "\n"
        } else {
            for (i in 0 until depth) {
                result += "\t"
            }

            result += "#" + this.name + " " + this.attribute + "\n"
        }

        if (this.children != null) {
            val newDepth = depth + 1
            for (part in this.children!!) {
                result += part.print(newDepth)
            }
        }

        return result
    }
}
