package systems.intino.datamarts.subjectstore;

import it.unimi.dsi.fastutil.ints.IntArrayList;
import systems.intino.datamarts.subjectstore.helpers.SubjectQueryParser;
import systems.intino.datamarts.subjectstore.helpers.SubjectQueryParser.Comparison;
import systems.intino.datamarts.subjectstore.model.Subject;
import systems.intino.datamarts.subjectstore.model.Term;
import systems.intino.datamarts.subjectstore.pools.LinkPool;
import systems.intino.datamarts.subjectstore.pools.StringPool;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.function.*;
import java.util.stream.IntStream;
import java.util.stream.Stream;

final class SubjectQueryEngine implements SubjectQuery {
	private static final int ShortWindow = 8;

	private record Selection(IntStream ids, IntFunction<Subject> open, Subject missing) {
		static Selection empty(Subject missing) {
			return new Selection(IntStream.empty(), ignored -> null, missing);
		}
	}

	private interface Source {
		Selection select(Group conditions, boolean shortCircuit);
	}

	private final Source source;
	private final List<Condition> conditions = new ArrayList<>();
	private final List<Order> orders = new ArrayList<>();
	private int offset;
	private int limit = Integer.MAX_VALUE;

	private SubjectQueryEngine(Source source) {
		this.source = source;
	}

	static SubjectQuery indexed(StringPool subjects, StringPool terms, LinkPool links, boolean global, IntFunction<Subject> open) {
		return new SubjectQueryEngine((conditions, shortCircuit) ->
				new Planner(subjects, terms, links, global, shortCircuit).select(conditions, open));
	}

	static SubjectQuery from(Supplier<List<Subject>> subjects) {
		return new SubjectQueryEngine((conditions, shortCircuit) -> {
			List<Subject> list = subjects.get();
			IntStream ids = IntStream.range(0, list.size()).filter(i -> conditions.matches(list.get(i)));
			return new Selection(ids, list::get, null);
		});
	}

	@Override
	public SubjectQuery filter(String text) {
		SubjectQueryParser.parse(text, this, this::whereAny);
		return this;
	}

	private void whereAny(List<Comparison> alternatives) {
		if (alternatives.size() == 1) add(condition(alternatives.getFirst()));
		else add(new Group(false, alternatives.stream().map(this::condition).toList()));
	}

	private Condition condition(Comparison comparison) {
		Tag tag = new Tag(comparison.tag());
		String operator = comparison.operator();
		List<String> values = comparison.values();
		if (!operator.equals("=") && !operator.equals("!="))
			return tag.compare(operator, values.getFirst());
		Condition condition = switch (values.size()) {
			case 0 -> tag.isEmpty();
			case 1 -> tag.eq(values.getFirst());
			default -> tag.group(comparison.all(), values.stream());
		};
		return operator.equals("!=") ? new Not(condition) : condition;
	}

	private SubjectQuery add(Condition condition) {
		conditions.add(condition);
		return this;
	}

	@Override
	public AttributeFilter where(String name) {
		return new Filter(new Tag(name), this::add);
	}

	static AttributeFilter emptyFilter(SubjectQuery empty) {
		return new Filter(new Tag(""), ignored -> empty);
	}

	static Predicate<String> equalTo(String expected) {
		return value -> value.equalsIgnoreCase(expected);
	}

	private record Filter(Tag tag, Function<Condition, SubjectQuery> add) implements AttributeFilter {
		public SubjectQuery satisfy(Predicate<String> test) { return add.apply(new Attribute(tag.name(), test, true)); }
		public SubjectQuery equals(String value) { return add.apply(tag.eq(value)); }
		public SubjectQuery notEquals(String value) { return add.apply(new Not(tag.eq(value))); }
		public SubjectQuery in(String... values) { return add.apply(tag.group(false, Arrays.stream(values))); }
		public SubjectQuery notIn(String... values) { return add.apply(new Not(tag.group(false, Arrays.stream(values)))); }
		public SubjectQuery allOf(String... values) { return add.apply(tag.group(true, Arrays.stream(values))); }
		public SubjectQuery isEmpty() { return add.apply(tag.isEmpty()); }
		public SubjectQuery isNotEmpty() { return add.apply(new Not(tag.isEmpty())); }
		public SubjectQuery greaterThan(Number n) { return add.apply(tag.compare(">", n.toString())); }
		public SubjectQuery greaterOrEqual(Number n) { return add.apply(tag.compare(">=", n.toString())); }
		public SubjectQuery lessThan(Number n) { return add.apply(tag.compare("<", n.toString())); }
		public SubjectQuery lessOrEqual(Number n) { return add.apply(tag.compare("<=", n.toString())); }
	}

	@Override
	public SubjectQuery isType(String type) {
		return isAnyType(type);
	}

	@Override
	public SubjectQuery isAnyType(String... types) {
		Set<String> accepted = Set.copyOf(Arrays.asList(types));
		return add(new Identifier(id -> {
			int dot = id.lastIndexOf('.');
			return accepted.contains(dot > id.lastIndexOf('/') ? id.substring(dot + 1) : "");
		}));
	}

	@Override
	public SubjectQuery isRoot() {
		return add(new Identifier(id -> id.indexOf('/') < 0));
	}

	@Override
	public SubjectQuery isChildOf(String parent) {
		return add(new Identifier(id -> parent.isEmpty() ? id.indexOf('/') < 0 :
				id.startsWith(parent) && id.lastIndexOf('/') == parent.length()));
	}

	@Override
	public SubjectQuery isUnderOf(String parent) {
		return add(new Identifier(id -> parent.isEmpty() || id.startsWith(parent) && id.startsWith("/", parent.length())));
	}

	@Override
	public SubjectQuery nameStartsWith(String value) {
		return name(n -> n.startsWith(value));
	}

	@Override
	public SubjectQuery nameContains(String value) {
		return name(n -> n.contains(value));
	}

	@Override
	public SubjectQuery nameEndsWith(String value) {
		return name(n -> n.endsWith(value));
	}

	private SubjectQuery name(Predicate<String> test) {
		return add(new Identifier(id -> test.test(Subject.of(id).name())));
	}

	@Override
	public SubjectQuery orderBy(String tag, Comparator<String> comparator) {
		orders.add(new Order(tag, comparator));
		return this;
	}

	@Override
	public SubjectQuery offset(int value) {
		if (value < 0) throw new IllegalArgumentException("Negative offset");
		offset = value;
		return this;
	}

	@Override
	public SubjectQuery limit(int value) {
		if (value < 0) throw new IllegalArgumentException("Negative limit");
		limit = value;
		return this;
	}

	private Selection select(boolean shortCircuit) {
		return limit == 0 ? Selection.empty(null)
				: source.select(new Group(true, conditions), shortCircuit);
	}

	@Override
	public int size() {
		return (int) select(false).ids().skip(offset).limit(limit).count();
	}

	@Override
	public boolean isEmpty() {
		return select(offset == 0).ids().skip(offset).findFirst().isEmpty();
	}

	@Override
	public Subject first() {
		Selection selection = select(orders.isEmpty() && offset == 0);
		return results(selection, 1).findFirst().orElse(selection.missing());
	}

	@Override
	public Stream<Subject> stream() {
		return results(select(orders.isEmpty() && (long) offset + limit <= ShortWindow), limit);
	}

	@Override
	public List<Subject> collect() {
		return stream().toList();
	}

	private record Order(String tag, Comparator<String> comparator) {}
	private record Ranked(int id, String[] keys) {}

	private Ranked rank(int id, IntFunction<Subject> open) {
		Subject subject = open.apply(id);
		String[] keys = new String[orders.size()];
		for (int i = 0; i < keys.length; i++) keys[i] = subject.get(orders.get(i).tag());
		return new Ranked(id, keys);
	}

	private int compare(Ranked left, Ranked right) {
		for (int i = 0; i < orders.size(); i++) {
			int result = orders.get(i).comparator().compare(left.keys[i], right.keys[i]);
			if (result != 0) return result;
		}
		return Integer.compare(left.id, right.id);
	}

	private Stream<Subject> results(Selection selection, int requested) {
		IntStream ids = selection.ids();
		IntFunction<Subject> open = selection.open();
		int count = Math.min(requested, limit);
		if (orders.isEmpty() || count == 0) return ids.skip(offset).limit(count).mapToObj(open);
		long window = (long) offset + count;
		Stream<Ranked> ranked = ids.mapToObj(id -> rank(id, open));
		if (window == 1) return ranked.min(this::compare).stream().map(r -> open.apply(r.id));
		if (window < Integer.MAX_VALUE) ranked = best(ranked, window);
		return ranked.sorted(this::compare).skip(offset).limit(count).map(r -> open.apply(r.id));
	}

	private Stream<Ranked> best(Stream<Ranked> ranked, long window) {
		PriorityQueue<Ranked> heap = new PriorityQueue<>((a, b) -> compare(b, a));
		ranked.forEach(item -> {
			if (heap.size() < window) heap.add(item);
			else if (compare(item, heap.element()) < 0) {
				heap.remove();
				heap.add(item);
			}
		});
		return heap.stream();
	}

	private sealed interface Condition {
		default boolean matches(Subject subject) {
			return switch (this) {
				case Identifier id -> id.test.test(subject.identifier());
				case Attribute a -> subject.terms(a.tag).anyMatch(t -> a.test.test(t.value()));
				case Not n -> !n.condition.matches(subject);
				case Group g -> {
					for (Condition c : g.members)
						if (c.matches(subject) != g.conjunction) yield !g.conjunction;
					yield g.conjunction;
				}
			};
		}
	}

	private static final class Attribute implements Condition {
		private final String tag;
		private final Predicate<String> test;
		private final boolean custom;
		private volatile Matches matches;

		Attribute(String tag, Predicate<String> test) {
			this(tag, test, false);
		}

		Attribute(String tag, Predicate<String> test, boolean custom) {
			this.tag = tag;
			this.test = test;
			this.custom = custom;
		}

		private record Matches(int size, IntArrayList ids) {}

		IntArrayList cached(StringPool terms) {
			Matches previous = matches;
			if (previous == null || previous.size != terms.size()) return null;
			for (int i = 0; i < previous.ids.size(); i++)
				if (!terms.contains(previous.ids.getInt(i))) return null;
			return previous.ids;
		}
	}

	private record Identifier(Predicate<String> test) implements Condition {}
	private record Not(Condition condition) implements Condition {}
	private record Group(boolean conjunction, List<Condition> members) implements Condition {
		Group {
			members = List.copyOf(members);
		}
	}

	private record Tag(String name) {
		Condition eq(String value) {
			return new Attribute(name, equalTo(value));
		}

		Condition isEmpty() {
			return new Not(new Attribute(name, v -> !v.isEmpty()));
		}

		Condition group(boolean all, Stream<String> values) {
			return new Group(all, values.distinct().map(this::eq).toList());
		}

		Condition compare(String operator, String value) {
			IntPredicate accept = switch (operator) {
				case ">" -> n -> n > 0;
				case ">=" -> n -> n >= 0;
				case "<" -> n -> n < 0;
				case "<=" -> n -> n <= 0;
				default -> throw new IllegalArgumentException("Invalid comparison " + operator);
			};
			try {
				BigDecimal number = new BigDecimal(value);
				return new Attribute(name, v -> {
					try { return accept.test(new BigDecimal(v).compareTo(number)); }
					catch (NumberFormatException ignored) { return false; }
				});
			} catch (NumberFormatException ignored) {
				Instant instant;
				try { instant = Instant.parse(value); }
				catch (DateTimeParseException e) { throw new IllegalArgumentException("Expected number or ISO instant for " + name); }
				return new Attribute(name, v -> {
					try { return accept.test(Instant.parse(v).compareTo(instant)); }
					catch (DateTimeParseException invalid) { return false; }
				});
			}
		}
	}

	private static final class Planner {
		private final StringPool subjects;
		private final StringPool terms;
		private final LinkPool links;
		private final boolean global;
		private final boolean shortCircuit;
		private final Map<String, List<Attribute>> filters = new HashMap<>();
		private final Map<Attribute, IntArrayList> selections = new IdentityHashMap<>();

		Planner(StringPool subjects, StringPool terms, LinkPool links, boolean global, boolean shortCircuit) {
			this.terms = terms;
			this.global = global;
			this.shortCircuit = shortCircuit;
			this.subjects = subjects;
			this.links = links;
		}

		private void resolveTerms(Group conditions) {
			register(conditions);
			if (filters.isEmpty()) return;
			for (int id = 0; id < terms.size(); id++) {
				String term = terms.get(id);
				if (term == null) continue;
				int separator = term.indexOf('=');
				List<Attribute> attributes = filters.get(term.substring(0, separator).trim());
				if (attributes == null) continue;
				String value = Term.of(term).value();
				for (Attribute a : attributes)
					if (a.test.test(value)) selections.get(a).add(id);
			}
			for (List<Attribute> attributes : filters.values())
				for (Attribute a : attributes) {
					IntArrayList ids = selections.get(a);
					if (!a.custom && ids.size() <= ShortWindow) a.matches = new Attribute.Matches(terms.size(), ids);
				}
		}

		private void register(Condition condition) {
			switch (condition) {
				case Group g -> g.members().forEach(this::register);
				case Not n -> register(n.condition());
				case Attribute a -> {
					if (!global && a.custom) return;
					IntArrayList cached = a.cached(terms);
					selections.put(a, cached != null ? cached : new IntArrayList());
					if (cached == null) filters.computeIfAbsent(a.tag, k -> new ArrayList<>()).add(a);
				}
				case Identifier ignored -> {}
			}
		}

		private record Plan(BitSet mask, IntPredicate residual) {
			IntStream candidates(StringPool subjects) {
				IntStream ids = mask == null ? IntStream.range(0, subjects.size()) : mask.stream();
				ids = ids.filter(subjects::contains);
				return residual == null ? ids : ids.filter(residual);
			}

			boolean test(int id) {
				return (mask == null || mask.get(id)) && (residual == null || residual.test(id));
			}
		}

		private Plan attribute(IntArrayList termIds) {
			if (shortCircuit && !termIds.isEmpty() && termIds.size() <= ShortWindow) {
				return new Plan(null, id -> {
					for (int i = 0; i < termIds.size(); i++)
						if (links.exists(id, termIds.getInt(i))) return true;
					return false;
				});
			}
			BitSet mask = new BitSet();
			for (int i = 0; i < termIds.size(); i++) links.addSubjectsWith(termIds.getInt(i), mask);
			return new Plan(mask, null);
		}

		Selection select(Group conditions, IntFunction<Subject> open) {
			if (global || terms.size() < subjects.size() / 8) resolveTerms(conditions);
			if (global) {
				for (Condition c : conditions.members())
					if (c instanceof Attribute a && selections.get(a).isEmpty())
						return Selection.empty(SubjectQuery.Empty.first());
			}
			return new Selection(plan(conditions).candidates(subjects), open, null);
		}

		private Plan plan(Condition condition) {
			return switch (condition) {
				case Attribute a -> selections.containsKey(a)
						? attribute(selections.get(a))
						: new Plan(null, id -> matches(id, a));
				case Identifier i -> new Plan(null, id -> i.test().test(subjects.get(id)));
				case Not n -> {
					Plan child = plan(n.condition());
					if (child.mask == null || child.residual != null) yield new Plan(null, id -> !child.test(id));
					child.mask.flip(0, subjects.size());
					yield child;
				}
				case Group group -> combine(group);
			};
		}

		private boolean matches(int id, Attribute attribute) {
			for (int termId : links.termsOf(id)) {
				Term term = Term.of(terms.get(termId));
				if (term.is(attribute.tag) && attribute.test.test(term.value())) return true;
			}
			return false;
		}

		private Plan combine(Group group) {
			if (group.members().isEmpty())
				return new Plan(group.conjunction() ? null : new BitSet(), null);
			Iterator<Condition> members = group.members().iterator();
			Plan result = plan(members.next());
			while (members.hasNext()) {
				Plan next = plan(members.next());
				result = group.conjunction() ? intersect(result, next) : union(result, next);
			}
			return result;
		}

		private Plan intersect(Plan left, Plan right) {
			BitSet mask = left.mask;
			if (mask == null) mask = right.mask;
			else if (right.mask != null) mask.and(right.mask);

			IntPredicate test = left.residual;
			if (test == null) test = right.residual;
			else if (right.residual != null) test = test.and(right.residual);
			return new Plan(mask, test);
		}

		private Plan union(Plan left, Plan right) {
			if (left.residual != null || right.residual != null)
				return new Plan(null, id -> left.test(id) || right.test(id));
			if (left.mask == null || right.mask == null) return new Plan(null, null);
			left.mask.or(right.mask);
			return left;
		}
	}
}
