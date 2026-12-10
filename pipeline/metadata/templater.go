package metadata

import (
	"bytes"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"text/template"

	"github.com/dominikbraun/graph"
	"github.com/elliotchance/orderedmap/v2"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/ozontech/file.d/cfg"
	"go.uber.org/zap"
)

type MetaData map[string]string

type ValueType string

const (
	// when template for a sinlge value (e.g., "{{ .key }}")
	SingleValueType ValueType = "single"

	// when template is complex and we have to use template.Execute (e.g., "value_{{ .key }}")
	TemplateValueType ValueType = "template"
)

// MetaTemplate holds the template and its original string
type MetaTemplate struct {
	Template *template.Template
	Source   string
}

// NewMetaTemplate creates a new TemplateWrapper with default function
func NewMetaTemplate(source string) *MetaTemplate {
	tmpl := template.Must(template.New("").Funcs(template.FuncMap{
		"default": func(defaultValue string, value any) any {
			if value == nil || value == "" {
				return defaultValue
			}
			return value
		},
		"trimSuffix": func(suffix, s string) string {
			return strings.TrimSuffix(s, suffix)
		},
		"trimPrefix": func(prefix, s string) string {
			return strings.TrimPrefix(s, prefix)
		},
		"splitList": func(sep, s string) []string {
			return strings.Split(s, sep)
		},
		"first": func(list []string) string {
			if len(list) == 0 {
				return ""
			}
			return list[0]
		},
		"last": func(list []string) string {
			if len(list) == 0 {
				return ""
			}
			return list[len(list)-1]
		},
	}).Parse(source))
	return &MetaTemplate{Template: tmpl, Source: source}
}

type metaValue struct {
	key string
	typ ValueType
}

type MetaTemplater struct {
	templates     map[string]*MetaTemplate
	singleValues  map[string]string
	orderedValues []metaValue
	poolValues    sync.Pool
	poolBuffer    sync.Pool
	logger        *zap.Logger
	cache         *lru.Cache[uint64, MetaData]
}

func NewMetaTemplater(templates cfg.MetaTemplates, logger *zap.Logger, cacheSize int) *MetaTemplater {
	// Regular expression to find ALL keys in the template strings (e.g., {{ .key }})
	re := regexp.MustCompile(`{{\s*([^}]+)\s*}}`)

	// Graph to manage dependencies between templates
	g := graph.New(graph.StringHash, graph.Directed(), graph.PreventCycles())

	// Build a dependency graph based on the templates
	for name, template := range templates {
		matches := re.FindAllStringSubmatch(template, -1)
		_ = g.AddVertex(name)

		// Iterate over all matches found in the template
		for _, match := range matches {
			if len(match) <= 1 {
				continue
			}
			expression := strings.TrimSpace(match[1])

			for component := range strings.FieldsSeq(expression) {
				// catch all variables
				if !strings.HasPrefix(component, ".") {
					continue
				}

				parts := strings.Split(component, ".")
				if len(parts) == 0 {
					continue
				}

				// extract top-nested variable (e.g., .headers.sub_header.sub_sub_header => .headers)
				topNestedVariable := parts[1]
				if _, exists := templates[topNestedVariable]; !exists {
					continue
				}

				if _, err := g.Vertex(topNestedVariable); err != nil {
					// The key vertex has not been added before
					_ = g.AddVertex(topNestedVariable)
				}
				// for variable name we need get topNestedVariable
				_ = g.AddEdge(topNestedVariable, name)
			}
		}
	}

	// Topological sort on the graph to determine the order of template processing
	orderedParams, _ := graph.TopologicalSort(g)

	compiledTemplates := make(map[string]*MetaTemplate)
	singleValues := make(map[string]string)

	// Regular expression to match single value templates (e.g., {{ .key }})
	singleValueRegex := regexp.MustCompile(`^\{\{\ +\.(\w+)\ +\}\}$`)

	// Ordered map to keep track of value types (single or template)
	valueTypes := orderedmap.NewOrderedMap[string, ValueType]()

	for i := 0; i <= len(orderedParams)-1; i++ {
		k := orderedParams[i]
		v := templates[k]
		vals := singleValueRegex.FindStringSubmatch(v)
		if len(vals) > 1 {
			// "{{ .key }}" - single value template
			singleValues[k] = vals[1]
			valueTypes.Set(k, SingleValueType)
		} else {
			// "value_{{ .key }}" - more complex template
			compiledTemplates[k] = NewMetaTemplate(v)
			valueTypes.Set(k, TemplateValueType)
		}
	}

	// Flatten the ordered map once: the topological order never changes after construction,
	// so the render path can iterate a plain slice instead of allocating and sorting on every call.
	orderedValues := make([]metaValue, 0, valueTypes.Len())
	for _, k := range valueTypes.Keys() {
		typ, _ := valueTypes.Get(k)
		orderedValues = append(orderedValues, metaValue{key: k, typ: typ})
	}

	cache, err := lru.New[uint64, MetaData](cacheSize)
	if err != nil {
		panic(err)
	}

	meta := MetaTemplater{
		templates:     compiledTemplates,
		singleValues:  singleValues,
		orderedValues: orderedValues,
		logger:        logger,
		poolValues: sync.Pool{
			New: func() any { return make(map[string]any) },
		},
		poolBuffer: sync.Pool{
			New: func() any { return new(bytes.Buffer) },
		},
		cache: cache,
	}

	return &meta
}

type Data interface {
	GetData() map[string]any
	GetCacheKey() uint64
}

func (m *MetaTemplater) Render(data Data) (MetaData, error) {
	// Create a unique cache key based on the input data
	cacheKey := data.GetCacheKey()

	// Check if the result is already cached before rendering anything
	if cachedMeta, found := m.cache.Get(cacheKey); found {
		return cachedMeta, nil
	}

	initValues := data.GetData()
	meta := MetaData{}

	// Hold values that can reference both the initial data and already rendered meta fields.
	// The map is pooled to avoid a fresh allocation on every cache miss.
	values := m.poolValues.Get().(map[string]any)
	for key, value := range initValues {
		values[key] = value
	}

	var tplOutput *bytes.Buffer
	if len(m.templates) > 0 {
		tplOutput = m.poolBuffer.Get().(*bytes.Buffer)
		defer m.poolBuffer.Put(tplOutput)
	}

	// Iterate in the precomputed topological order to process each template or single value
	for _, mv := range m.orderedValues {
		k := mv.key
		if mv.typ == SingleValueType {
			tmpl := m.singleValues[k]
			if val, ok := values[tmpl]; ok {
				str := valueToString(val)
				meta[k] = str
				values[k] = str
			} else {
				m.logger.Error(
					fmt.Sprintf("cannot render meta field %s: no value {{ .%s }}", k, tmpl),
				)
			}
		} else if mv.typ == TemplateValueType {
			tmpl := m.templates[k]
			tplOutput.Reset()
			err := tmpl.Template.Execute(tplOutput, values)
			if err != nil {
				m.logger.Error(
					fmt.Sprintf("cannot render meta field %s", k),
					zap.String("template", tmpl.Source),
					zap.Error(err),
				)
				meta[k] = err.Error()
			} else {
				str := tplOutput.String()
				meta[k] = str
				values[k] = str
			}
		}
	}

	m.cache.Add(cacheKey, meta)

	clear(values)
	m.poolValues.Put(values)

	return meta, nil
}

func valueToString(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case fmt.Stringer:
		return v.String()
	case uint64:
		return strconv.FormatUint(v, 10)
	case int64:
		return strconv.FormatInt(v, 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case int:
		return strconv.Itoa(v)
	default:
		return fmt.Sprintf("%v", value)
	}
}
