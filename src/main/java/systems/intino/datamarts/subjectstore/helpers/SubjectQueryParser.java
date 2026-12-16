package systems.intino.datamarts.subjectstore.helpers;

import systems.intino.datamarts.subjectstore.SubjectIndex;
import systems.intino.datamarts.subjectstore.SubjectQuery;
import systems.intino.datamarts.subjectstore.SubjectQuery.OrderType;

import java.util.*;
import java.util.function.Consumer;

public class SubjectQueryParser {
	private final SubjectIndex index;

	public SubjectQueryParser(SubjectIndex index) {
		this.index = index;
	}

	public SubjectQuery parse(String text) {
		return index.query().filter(text);
	}

	public record Comparison(String tag, String operator, List<String> values, boolean all) {
		public Comparison {
			values = List.copyOf(values);
		}
	}

	public static void parse(String text, SubjectQuery query, Consumer<List<Comparison>> onWhere) {
		new Parser(query, onWhere).parse(text);
	}

	private record Parser(SubjectQuery query, Consumer<List<Comparison>> onWhere) {
		void parse(String text) {
			if (text == null) throw new IllegalArgumentException("Query cannot be null");
			Set<String> pages = new HashSet<>();
			for (int start = 0; start < text.length();) {
				int end = separator(text, start, Character::isWhitespace);
				if (start < end) {
					String token = text.substring(start, end);
					try {
						clause(token, pages);
					} catch (IllegalArgumentException e) {
						throw new IllegalArgumentException("Invalid clause '" + token + "' at " + start + ": " + e.getMessage(), e);
					}
				}
				start = end + 1;
			}
		}

		private void clause(String token, Set<String> pages) {
			if (token.startsWith("name:")) {
				token = token.substring(5);
				if (!token.startsWith("starts:") && !token.startsWith("contains:") && !token.startsWith("ends:")) return;
			}
			int colon = separator(token, 0, c -> c == ':');
			String key = token.substring(0, colon);
			String raw = colon == token.length() ? "" : token.substring(colon + 1);
			switch (key) {
				case "root" -> query.isRoot();
				case "type" -> type(raw);
				case "starts" -> query.nameStartsWith(literal(raw));
				case "contains" -> query.nameContains(literal(raw));
				case "ends" -> query.nameEndsWith(literal(raw));
				case "in" -> query.isChildOf(literal(raw));
				case "under" -> query.isUnderOf(literal(raw));
				case "where" -> where(raw);
				case "order" -> order(raw);
				case "limit", "offset" -> {
					if (!pages.add(key)) throw new IllegalArgumentException("Duplicate " + key);
					int n = Integer.parseInt(raw);
					if (key.equals("limit")) query.limit(n);
					else query.offset(n);
				}
			}
		}

		private void type(String raw) {
			if (raw.isEmpty()) {
				query.isType("");
				return;
			}
			Cursor cursor = new Cursor(raw);
			List<String> types = new ArrayList<>();
			do {
				types.add(literal(cursor.word(",|&()")));
			} while (cursor.take(","));
			cursor.finish();
			query.isAnyType(types.toArray(String[]::new));
		}

		private void where(String raw) {
			Cursor cursor = new Cursor(raw);
			List<Comparison> alternatives = new ArrayList<>();
			try {
				cursor.expression(alternatives, 0);
				cursor.finish();
			} catch (IllegalArgumentException e) {
				if (separator(raw, 0, c -> c == '(' || c == ')') == raw.length()) throw e;
				onWhere.accept(List.of());
				return;
			}
			onWhere.accept(alternatives);
		}

		private void order(String raw) {
			int mark = separator(raw, 0, c -> c == '?');
			String tag = literal(raw.substring(0, mark));
			required(tag);
			String mode = null, direction = null;
			for (int start = mark + 1; start <= raw.length();) {
				int end = separator(raw, start, c -> c == '&');
				String option = literal(raw.substring(start, end)).toLowerCase(Locale.ROOT);
				if (mode == null && Set.of("text", "num", "time").contains(option)) mode = option;
				else if (direction == null && Set.of("asc", "desc").contains(option)) direction = option;
				start = end + 1;
			}
			boolean desc = "desc".equals(direction);
			OrderType type = switch (Objects.requireNonNullElse(mode, "text")) {
				case "num" -> desc ? OrderType.NumericDescending : OrderType.NumericAscending;
				case "time" -> desc ? OrderType.InstantDescending : OrderType.InstantAscending;
				default -> desc ? OrderType.TextDescending : OrderType.TextAscending;
			};
			query.orderBy(tag, type);
		}
	}

	private static boolean special(char c) {
		return Character.isWhitespace(c) || "\\:=?&,|!()<>\"'${}[]".indexOf(c) >= 0;
	}

	public static String escape(String literal) {
		StringBuilder result = new StringBuilder(literal.length());
		for (int i = 0; i < literal.length(); i++) {
			char c = literal.charAt(i);
			if (special(c)) result.append('\\');
			result.append(c);
		}
		return result.toString();
	}

	private static boolean escaped(String text, int i) {
		return text.charAt(i) == '\\' && i + 1 < text.length() && special(text.charAt(i + 1));
	}

	private static int separator(String text, int start, java.util.function.IntPredicate delimiter) {
		for (int i = start; i < text.length(); i++) {
			if (escaped(text, i)) i++;
			else if (delimiter.test(text.charAt(i))) return i;
		}
		return text.length();
	}

	private static String literal(String text) {
		if (text.indexOf('\\') < 0) return text;
		StringBuilder result = new StringBuilder(text.length());
		for (int i = 0; i < text.length(); i++) {
			if (escaped(text, i)) i++;
			result.append(text.charAt(i));
		}
		return result.toString();
	}

	private static String required(String value) {
		if (value.isEmpty()) throw new IllegalArgumentException("Missing value");
		return value;
	}

	private static final class Cursor {
		private final String text;
		private int pos;

		Cursor(String text) { this.text = text; }

		boolean take(String token) {
			if (!text.startsWith(token, pos)) return false;
			pos += token.length();
			return true;
		}

		void finish() {
			if (pos != text.length()) throw new IllegalArgumentException("Unexpected token at " + pos);
		}

		String word(String delimiters) {
			int start = pos;
			pos = separator(text, start, c -> delimiters.indexOf(c) >= 0);
			return required(text.substring(start, pos));
		}

		void expression(List<Comparison> alternatives, int depth) {
			if (depth > 64) throw new IllegalArgumentException("Excessive nesting");
			do {
				if (take("(")) {
					expression(alternatives, depth + 1);
					if (!take(")")) throw new IllegalArgumentException("Missing ')'");
				} else alternatives.add(comparison());
			} while (take("|"));
		}

		private Comparison comparison() {
			String tag = literal(word("!=<>()|&,"));
			for (String op : List.of(">=", "<=", ">", "<"))
				if (take(op)) return new Comparison(tag, op, List.of(literal(word("=<>!|&,()"))), false);
			String operator = operator();
			if (pos == text.length() || text.charAt(pos) == ')' || text.charAt(pos) == '|')
				return new Comparison(tag, operator, List.of(), false);
			List<String> values = new ArrayList<>();
			values.add(literal(word("<>!|&,()")));
			boolean all = text.startsWith("&", pos);
			while (take(all ? "&" : ","))
				values.add(literal(word("=<>!|&,()")));
			return new Comparison(tag, operator, values, all);
		}

		private String operator() {
			if (take("!=")) return "!=";
			if (take("=")) return "=";
			throw new IllegalArgumentException("Expected comparison at " + pos);
		}
	}
}
